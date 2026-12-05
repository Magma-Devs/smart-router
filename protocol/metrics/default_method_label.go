package metrics

import (
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	// defaultMethodPrefix mirrors chainlib's DefaultApiName — the prefix the chain
	// parser stamps on the synthetic Api it builds for a request that matched no
	// spec API. It is redeclared here rather than imported because chainlib already
	// imports this package; importing back would be a cycle (same situation as
	// batchMethodSeparator in batch_method_label.go).
	defaultMethodPrefix = "Default-"

	// DefaultMethodOther is the overflow bucket for unmatched-API method names past
	// the per-spec cap. Unmatched REST paths carry concrete values (block numbers,
	// addresses) where a matched API would carry a {placeholder}, so left alone the
	// label mints a new series per URL — 46k distinct method values observed on one
	// deployment from a single client polling /blocks/<n>/header/ with a trailing
	// slash the spec template did not match.
	DefaultMethodOther = defaultMethodPrefix + "other"

	// maxDefaultMethodsPerSpec caps how many distinct Default-* names one spec may
	// register. A genuinely-missing spec API produces ONE stable name — the useful
	// spec-gap signal this cap preserves — while a concrete-ID flood blows through
	// the budget immediately and every later name collapses to DefaultMethodOther.
	maxDefaultMethodsPerSpec = 32

	// defaultMethodIDPlaceholder stands in for a path segment that carries a concrete
	// value. It deliberately does not name the parameter: unlike a matched api, an
	// unmatched path has no spec template to take a name from, and inventing one would
	// make the label look like a template it is not.
	defaultMethodIDPlaceholder = "{}"

	// minValueSegmentLen is the length, in characters, at or above which a segment of an
	// unmatched path is a value the caller sent, not part of a route: an address, a hash, an
	// id. Such a segment is never kept in the method label (rulebook Part V, MAG-5258), unless
	// the chain's spec names it as a literal segment of one of its REST paths (RegisterRouteWords).
	// The specs carry hundreds of route words this long ("getdelegatedresourceaccountindexv2",
	// "getMasterchainInfo", "estimate_gas_price"), some with digits, and a request that matches
	// no api often still names one: a GET to a POST api, a trailing slash the template lacks. Kept
	// by name, they stay apart in the label; any other segment this long becomes
	// defaultMethodIDPlaceholder, whatever its characters, so no caller-sent text of 16 or more
	// characters reaches a label value. Shorter values are caught by their own shape: digits, or
	// 0x and hex.
	minValueSegmentLen = 16
)

// defaultMethodShape collapses concrete identifiers in an unmatched REST path to
// defaultMethodIDPlaceholder, so /blocks/1/header and /blocks/12/header become the one
// shape /blocks/{}/header. The per-spec budget is then spent on path SHAPES rather than
// on one entry per block number, which is what keeps a flood from reaching the cap at
// all — the cap stays the backstop for genuinely pathological specs. routeWords is the
// chain's REST route words (routeWordRegistry.of): a segment of minValueSegmentLen or more
// characters is kept only when it is one of them.
//
// Only paths are reshaped. A JSON-RPC method name is already a stable identifier and
// several carry digits that are part of the name (web3_clientVersion,
// eth_getBlockByNumber), so anything not starting with "/" is returned untouched.
//
// The result is idempotent: defaultMethodIDPlaceholder is not itself a concrete
// identifier, so reshaping an already-reshaped path is a no-op. That matters because
// the public recorders delegate to one another and normalize at each boundary.
func defaultMethodShape(method string, routeWords map[string]struct{}) string {
	raw := strings.TrimPrefix(method, defaultMethodPrefix)
	if !strings.HasPrefix(raw, "/") {
		return method
	}

	segments := strings.Split(raw, "/")
	reshaped := false
	for i, segment := range segments {
		if isConcreteIDSegment(segment, routeWords) {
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
// the route: a block number, a hex address, or any segment of minValueSegmentLen or more
// characters that is not one of the chain's routeWords. A shorter segment that mixes letters
// is left alone, which is what keeps route elements such as "v1", "head", "latest" and
// "ledger_info" intact.
func isConcreteIDSegment(segment string, routeWords map[string]struct{}) bool {
	if segment == "" || segment == defaultMethodIDPlaceholder {
		return false
	}
	if isAllDigits(segment) {
		return true
	}
	if len(segment) > 2 && (strings.HasPrefix(segment, "0x") || strings.HasPrefix(segment, "0X")) && isHex(segment[2:]) {
		return true
	}
	if utf8.RuneCountInString(segment) < minValueSegmentLen {
		return false
	}
	_, isRouteWord := routeWords[segment]
	return !isRouteWord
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

// normalizeDefaultMethodLabel bounds the method label for unmatched ("Default-*")
// APIs in two steps: concrete identifiers in a path are collapsed to a shape
// (defaultMethodShape), then the first maxDefaultMethodsPerSpec distinct shapes per
// spec pass through and everything after collapses to DefaultMethodOther.
//
// Admission is monotone (see batchSignatureRegistry), so the same raw name maps to
// the same label value for the lifetime of the process — paired call sites such as
// the in-flight gauge's Add/Sub stay consistent. DefaultMethodOther itself passes
// through unconditionally, which is what makes the collapse idempotent.
func (m *SmartRouterMetricsManager) normalizeDefaultMethodLabel(spec, method string) string {
	if !strings.HasPrefix(method, defaultMethodPrefix) || method == DefaultMethodOther {
		return method
	}
	// Reshape before admitting so the budget counts shapes, not instances.
	method = defaultMethodShape(method, m.routeWords.of(spec))
	if !m.defaultMethods.admit(spec, method) {
		m.recordDefaultMethodOverflow(spec)
		return DefaultMethodOther
	}
	return method
}

func (m *SmartRouterMetricsManager) recordDefaultMethodOverflow(spec string) {
	if m == nil || m.defaultMethodOverflow == nil {
		return
	}
	m.defaultMethodOverflow.WithLabelValues(spec).Inc()
}

// routeWordRegistry holds each chain's REST route words, the segments its spec names in its REST
// paths, which an unmatched path's method label keeps (defaultMethodShape). A chain's set only
// grows: each registration publishes a new map holding the old words and the new, so a reader
// holds a map nobody writes.
type routeWordRegistry struct {
	lock  sync.RWMutex
	words map[string]map[string]struct{} // spec -> route words of minValueSegmentLen or more characters
}

func newRouteWordRegistry() *routeWordRegistry {
	return &routeWordRegistry{words: make(map[string]map[string]struct{})}
}

// of is spec's route words: nil, which keeps none, for a spec that registered none.
func (r *routeWordRegistry) of(spec string) map[string]struct{} {
	if r == nil {
		return nil
	}
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.words[spec]
}

func (r *routeWordRegistry) add(spec string, words []string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	existing := r.words[spec]
	merged := make(map[string]struct{}, len(existing)+len(words))
	for word := range existing {
		merged[word] = struct{}{}
	}
	for _, word := range words {
		// A shorter word is never replaced by length, so only these need keeping.
		if utf8.RuneCountInString(word) >= minValueSegmentLen {
			merged[word] = struct{}{}
		}
	}
	r.words[spec] = merged
}

// RegisterRouteWords records spec's REST route words (chainlib.RouteWords): in the method label
// of a request to spec that matched no api, a path segment of 16 or more characters is kept
// only when it is one of them, and every other one is replaced by {} (MAG-5258). Registering
// again adds to the words already registered.
func (m *SmartRouterMetricsManager) RegisterRouteWords(spec string, words []string) {
	if m == nil || m.routeWords == nil {
		return
	}
	m.routeWords.add(spec, words)
}
