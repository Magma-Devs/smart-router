package tracing

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
	"go.opentelemetry.io/otel/trace"
	grpccodes "google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// SmartRouterTracerName is the OTel instrumentation scope name used for all
// SmartRouter spans. Centralised here so call sites don't drift.
const SmartRouterTracerName = "smartrouter"

// tracer returns the smartrouter tracer. otel.Tracer is lazy-resolving so
// this is safe even before TraceManager.New() installs the global provider.
func tracer() trace.Tracer {
	return otel.Tracer(SmartRouterTracerName)
}

// StartServerSpan starts a SERVER-kind span. Use this for inbound request
// handling — e.g. the top-level relay span at the entry of SendRelay. There
// is no parent-recording guard here because a server span is by definition
// the start of a server-side trace; if no parent context is propagated the
// configured sampler decides whether to start a new root.
func StartServerSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	return tracer().Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer))
}

// StartClientSpan starts a CLIENT-kind child span only when the context
// already carries a recording parent. When called from a code path that
// has no parent span (e.g. internal init/crafted relays from
// sendCraftedRelays → sendRelayWithRetries), it returns the existing
// non-recording span so call sites can unconditionally defer span.End()
// without producing orphan root spans.
func StartClientSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	return startChildSpan(ctx, name, trace.WithSpanKind(trace.SpanKindClient))
}

// StartInternalSpan starts an INTERNAL-kind child span only when the
// context already carries a recording parent. Same orphan-root protection
// as StartClientSpan.
func StartInternalSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	return startChildSpan(ctx, name)
}

// startChildSpan starts a child span only under a recording parent, else returns the parent.
func startChildSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	parent := trace.SpanFromContext(ctx)
	if !parent.IsRecording() {
		return ctx, parent
	}
	return tracer().Start(ctx, name, opts...)
}

// --- Relay-span context plumbing ---

type relaySpanKey struct{}

// WithRelaySpan stores the inbound relay span on the context so deeply
// nested helpers (e.g. cache lookup) can decorate it directly without
// having to plumb the span through every function signature.
func WithRelaySpan(ctx context.Context, span trace.Span) context.Context {
	return context.WithValue(ctx, relaySpanKey{}, span)
}

// RelaySpanFromContext returns the inbound relay span previously stored
// via WithRelaySpan. When none was set it falls back to the current span
// in context (which may itself be a non-recording noop span).
func RelaySpanFromContext(ctx context.Context) trace.Span {
	if s, ok := ctx.Value(relaySpanKey{}).(trace.Span); ok {
		return s
	}
	return trace.SpanFromContext(ctx)
}

// --- Generic span attribute helpers ---

// RecordError records the error on the span and sets its status to Error.
func RecordError(span trace.Span, err error) {
	// Redacted before export: a transport failure's *url.Error carries the full
	// upstream url, whose path and query hold the vendor api key.
	err = utils.RedactSecretsErr(err)
	if msg := err.Error(); !utf8.ValidString(msg) {
		err = errors.New(validUTF8(msg))
	}
	span.RecordError(err)
	span.SetStatus(otelcodes.Error, err.Error())
}

// RecordBody records a body attribute on the span. Callers MUST gate the
// call with IsTraceBodyEnabled() — this function does not check the flag
// itself, so that the caller can also avoid the []byte conversion (and any
// other prep work) when --otel-trace-body is off. We pre-truncate to the
// SDK's configured OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT so a large body
// with a small cap doesn't pay a full string allocation before the SDK
// truncates.
func RecordBody(span trace.Span, attrKey string, body []byte) {
	if !span.IsRecording() {
		return
	}
	if bodyAttrLimit > 0 && len(body) > bodyAttrLimit {
		// Cut at a character boundary: a multi-byte character split here is invalid UTF-8.
		cut := bodyAttrLimit
		for cut > 0 && bodyAttrLimit-cut < utf8.UTFMax && !utf8.RuneStart(body[cut]) {
			cut--
		}
		body = body[:cut]
	}
	span.SetAttributes(attribute.String(attrKey, validUTF8(string(body))))
}

// RecordRelayAttributes records the standard relay identification attributes
// (GUID, chain ID, API interface) at the entry of a relay span.
func RecordRelayAttributes(span trace.Span, guid uint64, chainID, apiInterface string) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(
		attribute.String(attrRelayGUID, strconv.FormatUint(guid, 10)),
		attribute.String(attrRelayChainID, chainID),
		attribute.String(attrRelayAPIInterface, apiInterface),
	)
}

// RecordRelayMethod records the parsed API method name on the span.
func RecordRelayMethod(span trace.Span, methodName string) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(attribute.String(attrRelayMethod, validUTF8(methodName)))
}

// RecordProviderAttributes records per-provider identification attributes
// (GUID and provider address) on a provider-scoped span.
func RecordProviderAttributes(span trace.Span, guid uint64, providerAddress string) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(
		attribute.String(attrRelayGUID, strconv.FormatUint(guid, 10)),
		attribute.String(attrProviderAddress, providerAddress),
	)
}

// RecordConsistencyStats records consistency filter counts on the span.
func RecordConsistencyStats(span trace.Span, total, passed, rejected int) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(
		attribute.Int(attrConsistencyTotal, total),
		attribute.Int(attrConsistencyPassed, passed),
		attribute.Int(attrConsistencyRejected, rejected),
	)
}

// RecordCacheResult records a cache lookup outcome (hit/miss) and its
// latency on the cache lookup child span, AND bubbles `cache.hit` up to
// the inbound relay span (if one is on the context) so TraceQL filters on
// the top-level trace (`{name="smartrouter.SendRelay" && cache.hit=true}`)
// work as operators expect.
func RecordCacheResult(ctx context.Context, span trace.Span, cacheTier, outcome string, hit bool, latencyMs float64) {
	if span.IsRecording() {
		span.SetAttributes(
			attribute.Bool(attrCacheHit, hit),
			attribute.Float64(attrCacheLatencyMs, latencyMs),
			attribute.String(attrCacheTier, cacheTier),
			attribute.String(attrCacheOutcome, outcome),
		)
	}
	if relaySpan := RelaySpanFromContext(ctx); relaySpan.IsRecording() {
		// cache.hit mirrors every lookup (last write wins, so a primary miss
		// followed by a secondary hit leaves true); cache.tier is stamped only by
		// the tier that actually served, so the parent answers "which cache?"
		// without a child-span walk.
		relaySpan.SetAttributes(attribute.Bool(attrCacheHit, hit))
		if hit {
			relaySpan.SetAttributes(attribute.String(attrCacheTier, cacheTier))
		}
	}
}

// RecordSessionStats records session manager requested/acquired counts.
func RecordSessionStats(span trace.Span, requested, acquired int) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(
		attribute.Int(attrSessionRequested, requested),
		attribute.Int(attrSessionAcquired, acquired),
	)
}

// RecordRetryCount records the total number of retry batches dispatched
// for a relay. Negative values are clamped to 0 (e.g. cache hit, no
// batches dispatched).
func RecordRetryCount(span trace.Span, retries int) {
	if !span.IsRecording() {
		return
	}
	if retries < 0 {
		retries = 0
	}
	span.SetAttributes(attribute.Int(attrRelayRetryCount, retries))
}

// RecordRelayAttempt records the 1-indexed batch number this provider
// call belongs to. All parallel calls in the same batch (cross-validation)
// share the same value.
func RecordRelayAttempt(span trace.Span, attempt int) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(attribute.Int(attrRelayAttempt, attempt))
}

// --- Semconv-aligned HTTP/gRPC client span helpers ---

// RecordHTTPRequest sets `http.method`, `http.scheme` and `net.peer.port`, read from the node
// url, and `net.peer.name` as peerName, the name the router's log lines give the node
// (metrics.NodeLogName), on a client-kind HTTP span. Spans leave the process for a collector, and
// a vendor can put its api key in any part of a node url, its host included: no part of the url
// but its scheme and port is recorded. Call once when the span is started, before the request is
// dispatched, so the attributes are present even if the request later errors out.
func RecordHTTPRequest(span trace.Span, method, urlStr, peerName string) {
	if !span.IsRecording() {
		return
	}
	attrs := []attribute.KeyValue{semconv.HTTPMethod(validUTF8(method))}
	if u, err := url.Parse(urlStr); err == nil && u.Scheme != "" {
		attrs = append(attrs, semconv.HTTPScheme(validUTF8(u.Scheme)))
	}
	attrs = appendNetPeer(attrs, urlStr, peerName)
	span.SetAttributes(attrs...)
}

// RecordHTTPResponse records `http.status_code` and
// `http.response_content_length` on a client HTTP span. Skipped when
// response is nil (transport error before a response was received).
func RecordHTTPResponse(span trace.Span, response *routersession.HTTPDirectRPCResponse) {
	if response != nil {
		recordResponse(span, response.StatusCode, len(response.Body))
	}
}

// RecordGRPCRequest sets `rpc.system`="grpc", `rpc.service`, `rpc.method`,
// `net.peer.name` as peerName and `net.peer.port` from the node url on a
// client-kind gRPC span, as RecordHTTPRequest does. methodPath is split into service+method by the last "/" if present
// (e.g. "cosmos.bank.v1beta1.Query/Balance" → service="cosmos.bank.v1beta1.Query",
// method="Balance"). Paths without a slash are recorded as method only.
func RecordGRPCRequest(span trace.Span, methodPath, urlStr, peerName string) {
	if !span.IsRecording() {
		return
	}
	service, method := splitGRPCMethod(validUTF8(methodPath))
	attrs := []attribute.KeyValue{
		semconv.RPCSystemGRPC,
		semconv.RPCMethod(method),
	}
	if service != "" {
		attrs = append(attrs, semconv.RPCService(service))
	}
	attrs = appendNetPeer(attrs, urlStr, peerName)
	span.SetAttributes(attrs...)
}

// RecordGRPCResponse records the gRPC status and payload size on a client gRPC span.
// Skipped when response is nil. DirectRPCResponse.StatusCode holds http.StatusOK for a
// reply and the gRPC code for an error, so the code goes under `rpc.grpc.status_code`: 0
// for a reply, the node's code for an error. A gRPC code never lands in
// `http.status_code`, where 14 or 5 would read as an HTTP status (MAG-5444). A reply
// keeps `http.status_code`=200 as before.
func RecordGRPCResponse(span trace.Span, response *routersession.DirectRPCResponse) {
	if response == nil || !span.IsRecording() {
		return
	}
	if response.StatusCode == http.StatusOK {
		recordResponse(span, response.StatusCode, len(response.Data))
		span.SetAttributes(semconv.RPCGRPCStatusCodeOk)
		return
	}
	span.SetAttributes(
		semconv.RPCGRPCStatusCodeKey.Int(grpcSpanStatusCode(response.StatusCode)),
		semconv.HTTPResponseContentLength(len(response.Data)),
	)
}

// grpcSpanStatusCode is the gRPC code a failed relay's span reports: the node's own code,
// or UNKNOWN for an error that carried no status (the router marks that with a code
// outside 0-16, common.GRPCStatusCodeOnFailedMessages), as status.Code reports such an
// error.
func grpcSpanStatusCode(code int) int {
	if code < int(grpccodes.OK) || code > int(grpccodes.Unauthenticated) {
		return int(grpccodes.Unknown)
	}
	return code
}

// recordResponse records `http.status_code` and `http.response_content_length` on a client span.
func recordResponse(span trace.Span, statusCode, contentLength int) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(
		semconv.HTTPStatusCode(statusCode),
		semconv.HTTPResponseContentLength(contentLength),
	)
}

// appendNetPeer appends `net.peer.name` as peerName, when it is set, and `net.peer.port` from the
// url when it names one. The url's host is never recorded. Best-effort: a malformed url and a
// missing port are skipped.
func appendNetPeer(attrs []attribute.KeyValue, urlStr, peerName string) []attribute.KeyValue {
	if peerName != "" {
		attrs = append(attrs, semconv.NetPeerName(validUTF8(peerName)))
	}
	if urlStr == "" {
		return attrs
	}
	u, err := url.Parse(urlStr)
	if err != nil {
		return attrs
	}
	if port := u.Port(); port != "" {
		if p, perr := strconv.Atoi(port); perr == nil {
			attrs = append(attrs, semconv.NetPeerPort(p))
		}
	}
	return attrs
}

// splitGRPCMethod splits a gRPC method path of the form
// "package.Service/Method" into ("package.Service", "Method"). When the
// path has no "/", the entire string is treated as the method.
func splitGRPCMethod(methodPath string) (service, method string) {
	if i := strings.LastIndex(methodPath, "/"); i >= 0 {
		return strings.TrimPrefix(methodPath[:i], "/"), methodPath[i+1:]
	}
	return "", methodPath
}

// validUTF8 keeps a string that came with the request exportable: OTLP sends span
// attributes, events and status as protobuf strings, which must be valid UTF-8, and one
// invalid value drops the whole export batch.
func validUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}
