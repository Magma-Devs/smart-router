package metrics

import (
	"strconv"
	"strings"
	"unicode"
)

const (
	// defaultMethodPrefix mirrors chainlib's DefaultApiName — the prefix the chain
	// parser stamps on the synthetic Api it builds for a request that matched no
	// spec API. It is redeclared here rather than imported because chainlib already
	// imports this package; importing back would be a cycle (same situation as
	// batchMethodSeparator in batch_method_label.go).
	defaultMethodPrefix = "Default-"

	// DefaultMethodOther is the overflow bucket for unmatched-API method names past
	// the per-spec cap. Unmatched paths carry concrete values (block numbers,
	// addresses) where a matched API would carry a {placeholder}, so left alone the
	// label mints a new series per URL — 46k distinct method values observed on one
	// deployment from a single client polling /blocks/<n>/header/, a path the spec
	// template did not match then.
	DefaultMethodOther = defaultMethodPrefix + "other"

	// maxDefaultMethodsPerSpec caps how many distinct Default-* names one spec may
	// register. A missing spec API produces ONE stable name — the useful spec-gap
	// signal this cap preserves — while a concrete-ID flood blows through the budget
	// immediately and every later name collapses to DefaultMethodOther. An unmatched REST
	// name, which a request gives by URL, is a stable shape instead: a segment of 16 or more
	// characters the spec does not name reads {} there (url_method_label.go), so two
	// missing apis that differ only in such a segment share one name.
	maxDefaultMethodsPerSpec = 32

	// maxUnlistedMethodLabelBytes is the longest an unlisted method's label is, in bytes. Part I,
	// "A refusal scoped to one method or add-on" (line 904): "an unlisted method is
	// Default-REDACTED on REST and Tendermint URI, and elsewhere is cut to 64 bytes with control
	// characters escaped", and that event's method field is "normalised as the request counter's
	// method label" (line 930), whose unlisted names keep "32 shapes per spec, overflow in
	// smartrouter_default_method_overflow_total" (line 184). Nothing else bounds the name a caller
	// makes up: the gRPC server sets no header limit, so a method can be tens of kilobytes, and a
	// label value is kept in every series that carries it. A listed name is the spec's and is
	// never cut. REST keeps its path shape (urlMethodShape). A Tendermint URI's unlisted name is
	// Default-REDACTED on smartrouter_requests_outcome_total (RelayMetrics.MethodWithheld). On the
	// families that keep main's name it keeps main's shape and is cut like any other
	// (cutsUnlistedMethodLabel).
	//
	// Two unlisted names that share their first 64 bytes share one label. "Default-" leaves 56 bytes
	// of a gRPC name (the listener drops the call's leading slash), so the interchain-accounts
	// controller's Query/InterchainAccount and Query/Params, on a chain whose spec does not list them,
	// are both "Default-ibc.applications.interchain_accounts.controller.v1.Query". relay_end.method
	// keeps each name whole, up to 256 bytes, and that is where the weekly spec-gap review finds it.
	maxUnlistedMethodLabelBytes = 64

	// defaultMethodIDPlaceholder stands in for a path segment that carries a concrete
	// value. It deliberately does not name the parameter: unlike a matched api, an
	// unmatched path has no spec template to take a name from, and inventing one would
	// make the label look like a template it is not.
	defaultMethodIDPlaceholder = "{}"

	// minOpaqueIDLen is the length at or above which an alphanumeric segment carrying a
	// digit is read as an identifier rather than a path element. Measured over every
	// REST api segment in the specs: the longest real route segment carrying a digit is
	// 39 chars (TRX's gettriggerinputforshieldedtrc20contract) and the shortest real
	// identifier class starts at 43 (base58 of a 32-byte hash is 43-44 chars; bech32
	// addresses 44-45, Tezos block hashes 51). 43 is the top of that gap: it still
	// catches every identifier class while maximizing route-segment headroom, which is
	// the direction to err in — an under-collapsed value costs a budget entry the cap
	// absorbs, an over-collapsed route segment merges two real endpoints into one
	// series and cannot be undone.
	minOpaqueIDLen = 43
)

// defaultMethodShape collapses concrete identifiers in an unmatched name written as a
// path to defaultMethodIDPlaceholder, so /pkg.v1.Svc/12345 and /pkg.v1.Svc/678 become the
// one shape /pkg.v1.Svc/{}. It is the rule for a name that is not a REST path: a gRPC
// method, or a JSON-RPC method a caller wrote as a path. A REST name, which a request
// gives by URL, follows urlMethodShape instead (normalizeMethodLabelFor). The
// per-spec budget is then spent on SHAPES rather than on one entry per value, which is
// what keeps a flood from reaching the cap at all — the cap stays the backstop for
// genuinely pathological specs.
//
// Only paths are reshaped. A JSON-RPC method name is already a stable identifier and
// several carry digits that are part of the name (web3_clientVersion,
// eth_getBlockByNumber), so anything not starting with "/" is returned untouched.
//
// The result is idempotent: defaultMethodIDPlaceholder is not itself a concrete
// identifier, so reshaping an already-reshaped path is a no-op. That matters because
// the public recorders delegate to one another and normalize at each boundary.
func defaultMethodShape(method string) string {
	raw := strings.TrimPrefix(method, defaultMethodPrefix)
	if !strings.HasPrefix(raw, "/") {
		return method
	}

	segments := strings.Split(raw, "/")
	reshaped := false
	for i, segment := range segments {
		if isConcreteIDSegment(segment) {
			segments[i] = defaultMethodIDPlaceholder
			reshaped = true
		}
	}
	if !reshaped {
		return method
	}
	return defaultMethodPrefix + strings.Join(segments, "/")
}

// isConcreteIDSegment reports whether one path segment is a value rather than part of
// the route: a block number, a hex address, or an opaque hash. A segment that mixes
// letters without carrying an identifier's length is left alone, which is what keeps
// route elements such as "v1", "head", "latest" and "ledger_info" intact.
func isConcreteIDSegment(segment string) bool {
	if segment == "" || segment == defaultMethodIDPlaceholder {
		return false
	}
	if isAllDigits(segment) {
		return true
	}
	if len(segment) > 2 && (strings.HasPrefix(segment, "0x") || strings.HasPrefix(segment, "0X")) && isHex(segment[2:]) {
		return true
	}
	return len(segment) >= minOpaqueIDLen && hasDigit(segment) && isIDCharset(segment)
}

func isAllDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func isHex(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f', r >= 'A' && r <= 'F':
		default:
			return false
		}
	}
	return true
}

func hasDigit(s string) bool {
	for _, r := range s {
		if r >= '0' && r <= '9' {
			return true
		}
	}
	return false
}

// isIDCharset reports whether every rune could belong to an address or hash: letters,
// digits, and the few separators real identifiers use (bech32 "cosmos1...", "name@provider", prefixed
// ids). A segment containing anything else is not treated as opaque.
func isIDCharset(s string) bool {
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
		case r == '@' || r == '-' || r == '_' || r == '.' || r == ':':
		default:
			return false
		}
	}
	return true
}

// normalizeDefaultMethodLabel bounds the method label for unmatched ("Default-*")
// APIs in three steps: concrete identifiers in a path are collapsed to a shape
// (defaultMethodShape), the shape is cut to maxUnlistedMethodLabelBytes with its control
// characters escaped when cut is set (cutUnlistedMethodLabel), then the first
// maxDefaultMethodsPerSpec distinct shapes per spec pass through and everything after
// collapses to DefaultMethodOther. The budget bounds how many names, the cut how long one is.
//
// Admission is monotone (see batchSignatureRegistry), so the same raw name maps to
// the same label value for the lifetime of the process — paired call sites such as
// the in-flight gauge's Add/Sub stay consistent. DefaultMethodOther itself passes
// through unconditionally, which is what makes the collapse idempotent.
func (m *SmartRouterMetricsManager) normalizeDefaultMethodLabel(spec, method string, cut bool) string {
	if !strings.HasPrefix(method, defaultMethodPrefix) || method == DefaultMethodOther {
		return method
	}
	method = unlistedMethodLabel(method, cut)
	if !m.defaultMethods.admit(spec, method) {
		m.recordDefaultMethodOverflow(spec)
		return DefaultMethodOther
	}
	return method
}

// unlistedMethodLabel is an unlisted name's label before admission: its shape
// (defaultMethodShape), then cut to maxUnlistedMethodLabelBytes when cut is set
// (cutUnlistedMethodLabel). It shapes before it cuts, so the budget counts shapes, not instances,
// and a value is collapsed whole rather than kept in part. A name alone and the same name inside a
// batch signature (buildBatchSignature) both take this one form.
func unlistedMethodLabel(method string, cut bool) string {
	method = defaultMethodShape(method)
	if cut {
		method = cutUnlistedMethodLabel(method)
	}
	return method
}

func (m *SmartRouterMetricsManager) recordDefaultMethodOverflow(spec string) {
	if m == nil || m.defaultMethodOverflow == nil {
		return
	}
	m.defaultMethodOverflow.WithLabelValues(spec).Inc()
}

// cutUnlistedMethodLabel cuts an unlisted method's label, in its shape, to
// maxUnlistedMethodLabelBytes, with each control character escaped (escapeControlCharacters). A
// label within the bound and free of control characters comes back as it is, so a listed
// method's name, which never reaches here, and a label already cut are both left alone.
//
// The result is a fixed point of the normaliser, as the recorders that delegate to one another
// need: a cut can end the label in part of a segment that reads as a value ("12" of "12a"), which
// defaultMethodShape would collapse the next time round, so the cut label is shaped once more
// and, should the shape have made it longer ("5" became "{}"), cut again, where a lone "{" is no
// value.
func cutUnlistedMethodLabel(method string) string {
	cut := escapeControlCharacters(method, maxUnlistedMethodLabelBytes)
	if cut == method {
		return method
	}
	if reshaped := defaultMethodShape(cut); reshaped != cut {
		cut = escapeControlCharacters(reshaped, maxUnlistedMethodLabelBytes)
	}
	return cut
}

// escapeControlCharacters writes text with each control character escaped as Go writes it in a
// quoted string ("\n", "\x00", "\u0085"), and stops before the first rune or escape that
// would take it past limit bytes, so neither is ever split. text is valid UTF-8: the caller
// sends a name that is not to DefaultMethodOther first.
func escapeControlCharacters(text string, limit int) string {
	if len(text) <= limit && strings.IndexFunc(text, unicode.IsControl) < 0 {
		return text
	}
	var out strings.Builder
	for _, r := range text {
		piece := string(r)
		if unicode.IsControl(r) {
			piece = strconv.QuoteRune(r)
			piece = piece[1 : len(piece)-1]
		}
		if out.Len()+len(piece) > limit {
			break
		}
		out.WriteString(piece)
	}
	return out.String()
}
