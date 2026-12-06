package tracing

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// setupTestTracingWithExporter installs a TracerProvider with an in-memory
// span exporter so completed spans can be inspected.
func setupTestTracingWithExporter(t *testing.T) (trace.Tracer, *tracetest.InMemoryExporter) {
	t.Helper()

	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	return tp.Tracer("test"), exporter
}

func TestRecordError(t *testing.T) {
	tracer, exporter := setupTestTracingWithExporter(t)

	tests := []struct {
		name   string
		err    error
		errMsg string
	}{
		{
			name:   "simple error",
			err:    errors.New("connection refused"),
			errMsg: "connection refused",
		},
		{
			name:   "wrapped error",
			err:    errors.New("rpc failed: context deadline exceeded"),
			errMsg: "rpc failed: context deadline exceeded",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exporter.Reset()

			_, span := tracer.Start(context.Background(), "test-span")
			RecordError(span, tc.err)
			span.End()

			spans := exporter.GetSpans()
			require.Len(t, spans, 1)

			s := spans[0]
			require.Equal(t, otelcodes.Error, s.Status.Code)
			require.Equal(t, tc.errMsg, s.Status.Description)

			// Must have an event with the error recorded.
			require.NotEmpty(t, s.Events)
			foundException := false
			for _, ev := range s.Events {
				if ev.Name == "exception" {
					foundException = true
					break
				}
			}
			require.True(t, foundException, "span must contain an exception event")
		})
	}
}

func TestRecordBody(t *testing.T) {
	shortBody := []byte(`{"jsonrpc":"2.0","id":1}`)

	// RecordBody no longer self-gates on traceBodyEnabled — that check now
	// lives at the call site (see IsTraceBodyEnabled). These cases cover
	// what RecordBody itself is responsible for: handing the body to the
	// SDK and pre-truncating to the configured attribute-value limit.
	tests := []struct {
		name        string
		envLimit    string // OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT ("" = unset)
		body        []byte
		expectValue string
	}{
		{
			name:        "short body",
			body:        shortBody,
			expectValue: string(shortBody),
		},
		{
			name:        "nil body",
			body:        nil,
			expectValue: "",
		},
		{
			// Verifies the SDK's truncation contract on our behalf:
			// (1) the attribute is still PRESENT (SDK truncates, doesn't drop)
			// (2) value is the first `limit` bytes of the original
			// (3) no "...(truncated)" marker is added by the SDK
			name:        "body exceeding env limit, truncated by SDK",
			envLimit:    "100",
			body:        []byte(strings.Repeat("x", 200)),
			expectValue: strings.Repeat("x", 100),
		},
		{
			// With no env var set, the SDK default is -1 (unlimited), so the
			// full body must round-trip onto the span unchanged.
			name:        "no env limit, full body recorded",
			envLimit:    "",
			body:        []byte(strings.Repeat("x", 8192)),
			expectValue: strings.Repeat("x", 8192),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Each subtest gets a clean env so an OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT
			// from one case doesn't leak into the next. Set the limit BEFORE
			// constructing the TracerProvider — sdktrace.NewSpanLimits() reads
			// the env var at provider construction time, not at SetAttributes time.
			clearTracingEnv(t)
			if tc.envLimit != "" {
				t.Setenv("OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT", tc.envLimit)
			}

			tracer, exporter := setupTestTracingWithExporter(t)

			_, span := tracer.Start(context.Background(), "test-span")
			RecordBody(span, AttrRelayRequestBody, tc.body)
			span.End()

			spans := exporter.GetSpans()
			require.Len(t, spans, 1)

			var found bool
			var value string
			for _, attr := range spans[0].Attributes {
				if string(attr.Key) == AttrRelayRequestBody {
					found = true
					value = attr.Value.AsString()
					break
				}
			}

			require.True(t, found, "body attribute must be recorded")
			require.Equal(t, tc.expectValue, value)
		})
	}
}

// recordSpanWith runs fn against a fresh span and returns the recorded span's
// attributes as a map keyed by attribute name. If fn returns false, the
// resulting span is not started so the test can verify "no-op" behavior.
func recordSpanWith(t *testing.T, fn func(span trace.Span)) map[string]attribute.Value {
	t.Helper()
	tracer, exporter := setupTestTracingWithExporter(t)
	_, span := tracer.Start(context.Background(), "test-span")
	fn(span)
	span.End()

	spans := exporter.GetSpans()
	require.Len(t, spans, 1)

	out := make(map[string]attribute.Value, len(spans[0].Attributes))
	for _, attr := range spans[0].Attributes {
		out[string(attr.Key)] = attr.Value
	}
	return out
}

func TestRecordRelayAttributes(t *testing.T) {
	tests := []struct {
		name         string
		guid         uint64
		chainID      string
		apiInterface string
	}{
		{name: "typical relay", guid: 12345, chainID: "ETH1", apiInterface: "jsonrpc"},
		{name: "zero guid", guid: 0, chainID: "COSMOSHUB", apiInterface: "tendermintrpc"},
		{name: "max uint64 guid", guid: ^uint64(0), chainID: "COS5", apiInterface: "rest"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordRelayAttributes(span, tc.guid, tc.chainID, tc.apiInterface)
			})

			require.Equal(t, strconv.FormatUint(tc.guid, 10), attrs[attrRelayGUID].AsString())
			require.Equal(t, tc.chainID, attrs[attrRelayChainID].AsString())
			require.Equal(t, tc.apiInterface, attrs[attrRelayAPIInterface].AsString())
		})
	}
}

func TestRecordRelayMethod(t *testing.T) {
	tests := []struct {
		name       string
		methodName string
	}{
		{name: "eth_blockNumber", methodName: "eth_blockNumber"},
		{name: "empty method", methodName: ""},
		{name: "namespaced method", methodName: "cosmos.bank.v1beta1.Query/TotalSupply"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordRelayMethod(span, tc.methodName)
			})

			require.Equal(t, tc.methodName, attrs[attrRelayMethod].AsString())
		})
	}
}

func TestRecordProviderAttributes(t *testing.T) {
	tests := []struct {
		name            string
		guid            uint64
		providerAddress string
	}{
		{name: "typical provider", guid: 999, providerAddress: "provider@1abc"},
		{name: "zero guid", guid: 0, providerAddress: "provider@1xyz"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordProviderAttributes(span, tc.guid, tc.providerAddress)
			})

			require.Equal(t, strconv.FormatUint(tc.guid, 10), attrs[attrRelayGUID].AsString())
			require.Equal(t, tc.providerAddress, attrs[attrProviderAddress].AsString())
		})
	}
}

func TestRecordConsistencyStats(t *testing.T) {
	tests := []struct {
		name                    string
		total, passed, rejected int
	}{
		{name: "all passed", total: 5, passed: 5, rejected: 0},
		{name: "all rejected", total: 5, passed: 0, rejected: 5},
		{name: "mixed", total: 10, passed: 7, rejected: 3},
		{name: "zeros", total: 0, passed: 0, rejected: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordConsistencyStats(span, tc.total, tc.passed, tc.rejected)
			})

			require.Equal(t, int64(tc.total), attrs[attrConsistencyTotal].AsInt64())
			require.Equal(t, int64(tc.passed), attrs[attrConsistencyPassed].AsInt64())
			require.Equal(t, int64(tc.rejected), attrs[attrConsistencyRejected].AsInt64())
		})
	}
}

func TestRecordCacheResult(t *testing.T) {
	tests := []struct {
		name      string
		tier      string
		outcome   string
		hit       bool
		latencyMs float64
	}{
		{name: "primary cache hit", tier: "primary", outcome: "hit", hit: true, latencyMs: 1.5},
		{name: "primary cache miss", tier: "primary", outcome: "miss", hit: false, latencyMs: 0.3},
		{name: "secondary timeout", tier: "secondary", outcome: "timeout", hit: false, latencyMs: 50},
		{name: "zero latency", tier: "primary", outcome: "hit", hit: true, latencyMs: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordCacheResult(context.Background(), span, tc.tier, tc.outcome, tc.hit, tc.latencyMs)
			})

			require.Equal(t, tc.hit, attrs[attrCacheHit].AsBool())
			require.Equal(t, tc.latencyMs, attrs[attrCacheLatencyMs].AsFloat64())
			require.Equal(t, tc.tier, attrs[attrCacheTier].AsString())
			require.Equal(t, tc.outcome, attrs[attrCacheOutcome].AsString())
		})
	}
}

// TestRecordCacheResult_BubblesToRelaySpan verifies that cache.hit is mirrored
// onto the inbound relay span attached via WithRelaySpan, so TraceQL filters
// on the top-level trace can find cached responses.
func TestRecordCacheResult_BubblesToRelaySpan(t *testing.T) {
	tracer, exporter := setupTestTracingWithExporter(t)

	ctx, relaySpan := tracer.Start(context.Background(), "smartrouter.SendRelay")
	ctx = WithRelaySpan(ctx, relaySpan)
	_, cacheSpan := tracer.Start(ctx, "smartrouter.CacheLookup")

	RecordCacheResult(ctx, cacheSpan, "secondary", "hit", true, 1.2)

	cacheSpan.End()
	relaySpan.End()

	spans := exporter.GetSpans()
	require.Len(t, spans, 2)

	// Verify cache.hit landed on BOTH spans (the cache lookup child and the
	// relay parent), and the serving tier is stamped on both — the parent gets
	// cache.tier only on a hit, identifying which cache served without a
	// child-span walk.
	for _, s := range spans {
		var hit, hitFound bool
		var tier string
		for _, attr := range s.Attributes {
			switch string(attr.Key) {
			case attrCacheHit:
				hit = attr.Value.AsBool()
				hitFound = true
			case attrCacheTier:
				tier = attr.Value.AsString()
			}
		}
		require.True(t, hitFound, "cache.hit must be present on %s", s.Name)
		require.True(t, hit, "cache.hit must be true on %s", s.Name)
		require.Equal(t, "secondary", tier, "cache.tier must identify the serving tier on %s", s.Name)
	}
}

func TestRecordSessionStats(t *testing.T) {
	tests := []struct {
		name                string
		requested, acquired int
	}{
		{name: "all acquired", requested: 3, acquired: 3},
		{name: "partial", requested: 5, acquired: 2},
		{name: "none acquired", requested: 4, acquired: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordSessionStats(span, tc.requested, tc.acquired)
			})

			require.Equal(t, int64(tc.requested), attrs[attrSessionRequested].AsInt64())
			require.Equal(t, int64(tc.acquired), attrs[attrSessionAcquired].AsInt64())
		})
	}
}

// Semconv 1.21 keys we assert against in the HTTP/gRPC tests below.
const (
	keyHTTPMethod                = "http.method"
	keyHTTPURL                   = "http.url"
	keyHTTPStatusCode            = "http.status_code"
	keyHTTPResponseContentLength = "http.response_content_length"
	keyHTTPScheme                = "http.scheme"
	keyNetPeerName               = "net.peer.name"
	keyNetPeerPort               = "net.peer.port"
	keyRPCSystem                 = "rpc.system"
	keyRPCService                = "rpc.service"
	keyRPCMethod                 = "rpc.method"
	keyRPCGRPCStatusCode         = "rpc.grpc.status_code"
)

func TestRecordHTTPRequest(t *testing.T) {
	// Spans leave the process for a collector, and a vendor can put its api key in any part of a
	// node url, its host included: the span holds the url's scheme and port, and names the node as
	// the log lines do (peerName), never by the url's host, path or query.
	tests := []struct {
		name         string
		method       string
		url          string
		peerName     string
		expectScheme string
		expectPort   int64
	}{
		{
			name:         "URL with explicit port",
			method:       "POST",
			url:          "https://provider.example.com:8443/jsonrpc",
			peerName:     "node-a/7b58e34d",
			expectScheme: "https",
			expectPort:   8443,
		},
		{
			name:         "URL without port",
			method:       "GET",
			url:          "https://provider.example.com/jsonrpc",
			peerName:     "node-a/7b58e34d",
			expectScheme: "https",
		},
		{
			name:         "api key in a host label never reaches the span",
			method:       "POST",
			url:          "https://AbC123SecretKey.provider.example.com/rpc",
			peerName:     "node-a/7b58e34d",
			expectScheme: "https",
		},
		{
			name:         "api key in path never reaches the span",
			method:       "POST",
			url:          "https://provider.example.com/v2/AbC123SecretKey",
			peerName:     "node-a/7b58e34d",
			expectScheme: "https",
		},
		{
			name:         "api key in query never reaches the span",
			method:       "POST",
			url:          "https://provider.example.com/rpc?apikey=AbC123SecretKey",
			peerName:     "node-a/7b58e34d",
			expectScheme: "https",
		},
		{
			name:   "malformed URL and no peer name record the method alone",
			method: "POST",
			url:    "not-a-url",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordHTTPRequest(span, tc.method, tc.url, tc.peerName)
			})

			require.Equal(t, tc.method, attrs[keyHTTPMethod].AsString())
			require.NotContains(t, attrs, keyHTTPURL)
			for key, value := range attrs {
				require.NotContains(t, value.String(), "AbC123SecretKey", key)
				require.NotContains(t, value.String(), "provider.example.com", key)
			}
			if tc.expectScheme != "" {
				require.Equal(t, tc.expectScheme, attrs[keyHTTPScheme].AsString())
			} else {
				require.NotContains(t, attrs, keyHTTPScheme)
			}
			if tc.peerName != "" {
				require.Equal(t, tc.peerName, attrs[keyNetPeerName].AsString())
			} else {
				require.NotContains(t, attrs, keyNetPeerName)
			}
			if tc.expectPort != 0 {
				require.Equal(t, tc.expectPort, attrs[keyNetPeerPort].AsInt64())
			} else {
				require.NotContains(t, attrs, keyNetPeerPort)
			}
		})
	}
}

func TestRecordHTTPResponse(t *testing.T) {
	tests := []struct {
		name                string
		response            *routersession.HTTPDirectRPCResponse
		expectResponseAttrs bool
		expectStatus        int
		expectSize          int
	}{
		{
			name:                "200 with body",
			response:            &routersession.HTTPDirectRPCResponse{StatusCode: 200, Body: []byte(`{"result":1}`)},
			expectResponseAttrs: true,
			expectStatus:        200,
			expectSize:          12,
		},
		{
			name:                "500 with empty body",
			response:            &routersession.HTTPDirectRPCResponse{StatusCode: 500, Body: nil},
			expectResponseAttrs: true,
			expectStatus:        500,
			expectSize:          0,
		},
		{
			name:                "nil response (transport error)",
			response:            nil,
			expectResponseAttrs: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordHTTPResponse(span, tc.response)
			})

			if tc.expectResponseAttrs {
				require.Equal(t, int64(tc.expectStatus), attrs[keyHTTPStatusCode].AsInt64())
				require.Equal(t, int64(tc.expectSize), attrs[keyHTTPResponseContentLength].AsInt64())
			} else {
				require.NotContains(t, attrs, keyHTTPStatusCode)
				require.NotContains(t, attrs, keyHTTPResponseContentLength)
			}
		})
	}
}

func TestRecordGRPCRequest(t *testing.T) {
	tests := []struct {
		name          string
		methodPath    string
		url           string
		expectService string
		expectMethod  string
		expectHost    string
	}{
		{
			name:          "fully qualified path",
			methodPath:    "cosmos.bank.v1beta1.Query/TotalSupply",
			url:           "grpc://provider.example.com:9090",
			expectService: "cosmos.bank.v1beta1.Query",
			expectMethod:  "TotalSupply",
			expectHost:    "node-a/7b58e34d",
		},
		{
			name:          "leading slash is trimmed from service",
			methodPath:    "/svc.Service/Method",
			url:           "grpc://provider.example.com",
			expectService: "svc.Service",
			expectMethod:  "Method",
			expectHost:    "node-a/7b58e34d",
		},
		{
			name:         "method only (no slash)",
			methodPath:   "BareMethod",
			url:          "",
			expectMethod: "BareMethod",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordGRPCRequest(span, tc.methodPath, tc.url, tc.expectHost)
			})
			for key, value := range attrs {
				require.NotContains(t, value.String(), "provider.example.com", key)
			}

			require.Equal(t, "grpc", attrs[keyRPCSystem].AsString())
			require.Equal(t, tc.expectMethod, attrs[keyRPCMethod].AsString())
			if tc.expectService != "" {
				require.Equal(t, tc.expectService, attrs[keyRPCService].AsString())
			} else {
				require.NotContains(t, attrs, keyRPCService)
			}
			if tc.expectHost != "" {
				require.Equal(t, tc.expectHost, attrs[keyNetPeerName].AsString())
			} else {
				require.NotContains(t, attrs, keyNetPeerName)
			}
		})
	}
}

// TestRecordGRPCResponse pins where a gRPC relay's status lands on its span. A failed
// relay's DirectRPCResponse carries the gRPC code in StatusCode, and that code must go under
// rpc.grpc.status_code only: under http.status_code, 14 or 5 read as an HTTP status, and a
// filter on http.status_code >= 500 misses every failed gRPC relay (MAG-5444).
func TestRecordGRPCResponse(t *testing.T) {
	tests := []struct {
		name             string
		response         *routersession.DirectRPCResponse
		expectHTTPStatus int // 0: no http.status_code
		expectGRPCStatus int // -1: no rpc.grpc.status_code
		expectSize       int // -1: no http.response_content_length
	}{
		{
			name:             "reply with data",
			response:         &routersession.DirectRPCResponse{StatusCode: 200, Data: []byte("hello world")},
			expectHTTPStatus: 200,
			expectGRPCStatus: 0,
			expectSize:       11,
		},
		{
			name:             "reply with empty data",
			response:         &routersession.DirectRPCResponse{StatusCode: 200, Data: nil},
			expectHTTPStatus: 200,
			expectGRPCStatus: 0,
			expectSize:       0,
		},
		{
			name:             "node error UNAVAILABLE",
			response:         &routersession.DirectRPCResponse{StatusCode: 14},
			expectGRPCStatus: 14,
			expectSize:       0,
		},
		{
			name:             "node error NOT_FOUND",
			response:         &routersession.DirectRPCResponse{StatusCode: 5, Data: []byte("details")},
			expectGRPCStatus: 5,
			expectSize:       7,
		},
		{
			name:             "error that carried no status",
			response:         &routersession.DirectRPCResponse{StatusCode: common.GRPCStatusCodeOnFailedMessages},
			expectGRPCStatus: 2, // UNKNOWN, as status.Code reads an error with no status
			expectSize:       0,
		},
		{
			name:             "nil response",
			response:         nil,
			expectGRPCStatus: -1,
			expectSize:       -1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := recordSpanWith(t, func(span trace.Span) {
				RecordGRPCResponse(span, tc.response)
			})

			if tc.expectHTTPStatus != 0 {
				require.Contains(t, attrs, keyHTTPStatusCode)
				require.Equal(t, int64(tc.expectHTTPStatus), attrs[keyHTTPStatusCode].AsInt64())
			} else {
				require.NotContains(t, attrs, keyHTTPStatusCode, "a gRPC code must not land in http.status_code")
			}
			if tc.expectGRPCStatus >= 0 {
				require.Contains(t, attrs, keyRPCGRPCStatusCode)
				require.Equal(t, int64(tc.expectGRPCStatus), attrs[keyRPCGRPCStatusCode].AsInt64())
			} else {
				require.NotContains(t, attrs, keyRPCGRPCStatusCode)
			}
			if tc.expectSize >= 0 {
				require.Contains(t, attrs, keyHTTPResponseContentLength)
				require.Equal(t, int64(tc.expectSize), attrs[keyHTTPResponseContentLength].AsInt64())
			} else {
				require.NotContains(t, attrs, keyHTTPResponseContentLength)
			}
		})
	}
}

func TestSplitGRPCMethod(t *testing.T) {
	tests := []struct {
		name          string
		path          string
		expectService string
		expectMethod  string
	}{
		{name: "fully qualified", path: "package.Service/Method", expectService: "package.Service", expectMethod: "Method"},
		{name: "leading slash trimmed", path: "/package.Service/Method", expectService: "package.Service", expectMethod: "Method"},
		{name: "no slash", path: "BareMethod", expectService: "", expectMethod: "BareMethod"},
		{name: "empty", path: "", expectService: "", expectMethod: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			service, method := splitGRPCMethod(tc.path)
			require.Equal(t, tc.expectService, service)
			require.Equal(t, tc.expectMethod, method)
		})
	}
}

func TestStartClientSpan_OrphanGuard(t *testing.T) {
	tracer, exporter := setupTestTracingWithExporter(t)
	// Make `tracer()` (used inside StartClientSpan) resolve to our test
	// provider. setupTestTracingWithExporter already installs it as the
	// global TracerProvider.
	_ = tracer

	t.Run("no parent → returns non-recording span, no orphan span exported", func(t *testing.T) {
		exporter.Reset()
		ctx, span := StartClientSpan(context.Background(), "smartrouter.relayInnerDirect")
		require.False(t, span.IsRecording(), "no parent → must not start a recording span")
		span.End()
		_ = ctx
		require.Empty(t, exporter.GetSpans(), "no orphan root span may be exported")
	})

	t.Run("recording parent → starts a real client span", func(t *testing.T) {
		exporter.Reset()
		parentCtx, parent := tracer.Start(context.Background(), "parent")
		ctx, span := StartClientSpan(parentCtx, "smartrouter.relayInnerDirect")
		require.True(t, span.IsRecording())
		span.End()
		parent.End()
		_ = ctx

		spans := exporter.GetSpans()
		require.Len(t, spans, 2)
		// SDK exports children before parents.
		require.Equal(t, "smartrouter.relayInnerDirect", spans[0].Name)
		require.Equal(t, trace.SpanKindClient, spans[0].SpanKind)
	})
}

func TestStartServerSpan_AlwaysCreatesServerSpan(t *testing.T) {
	tracer, exporter := setupTestTracingWithExporter(t)
	_ = tracer
	exporter.Reset()

	_, span := StartServerSpan(context.Background(), "smartrouter.SendRelay")
	require.True(t, span.IsRecording())
	span.End()

	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	require.Equal(t, trace.SpanKindServer, spans[0].SpanKind)
	require.Equal(t, "smartrouter.SendRelay", spans[0].Name)
}

// Every string a span exports is valid UTF-8, whatever the request carried: OTLP marshals
// them as protobuf strings, and one invalid value drops the whole export batch.
func TestSpanStringsAreValidUTF8(t *testing.T) {
	tracer, exporter := setupTestTracingWithExporter(t)
	prevLimit := bodyAttrLimit
	t.Cleanup(func() { bodyAttrLimit = prevLimit })
	bodyAttrLimit = 8

	_, span := tracer.Start(context.Background(), "test")
	RecordRelayMethod(span, "Default-/x/\xff")
	RecordGRPCRequest(span, "cosmos.Foo/\xfe", "http://node.example:9090", "node-\xfd")
	RecordHTTPRequest(span, "G\xffT", "http://node.example:1317/x", "node-\xfd")
	RecordBody(span, "body", []byte(`{"a":"xé"}`)) // the limit falls inside é
	RecordError(span, errors.New("bad \xff"))
	span.End()

	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	s := spans[0]
	for _, kv := range s.Attributes {
		if kv.Value.Type() == attribute.STRING {
			require.True(t, utf8.ValidString(kv.Value.AsString()), "attribute %s = %q", kv.Key, kv.Value.AsString())
		}
	}
	for _, ev := range s.Events {
		for _, kv := range ev.Attributes {
			require.True(t, utf8.ValidString(kv.Value.String()), "event %s attribute %s", ev.Name, kv.Key)
		}
	}
	require.True(t, utf8.ValidString(s.Status.Description), "status %q", s.Status.Description)

	body := ""
	for _, kv := range s.Attributes {
		if kv.Key == "body" {
			body = kv.Value.AsString()
		}
	}
	require.Equal(t, `{"a":"x`, body, "the cut backs off to the start of the split character")
}
