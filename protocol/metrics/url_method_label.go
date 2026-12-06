package metrics

import (
	"strings"
	"sync"
	"unicode/utf8"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// minURLValueSegmentLen is the length, in characters, at or above which a segment of an unmatched
// name a request gave by URL is a value the caller sent, not part of a route: an address, a hash,
// an id. The rulebook (Part I, R-D Metric): a path segment of 16 characters or more is never kept
// in a method label, as in relay_end's method (MAG-5258). One exception, disclosed in the PR that
// added it: a segment the chain's spec names as a literal of one of its paths on the interface
// (RegisterRouteWords) is the route, not the caller's text, and is kept. The specs carry hundreds
// of such words of 16 or more characters ("getdelegatedresourceaccountindexv2",
// "getMasterchainInfo", "estimate_gas_price", "consensus_params"), some with digits, and a request
// that matches no api often still names one: a POST to a path the spec serves over GET, or a path
// the spec does not list under a route it does. Kept by name, two such requests to two apis keep
// two rows. Any other segment this long becomes defaultMethodIDPlaceholder, whatever its characters.
// Shorter values are caught by their own shape: digits, or 0x and hex.
const minURLValueSegmentLen = 16

// labelNamesMethodByURL reports whether a request on apiInterface names its method by URL, which
// decides the rule an unmatched name's label follows. It mirrors relay_end's requestNamedByURL
// (rpcsmartrouter, which this package cannot import): JSON-RPC and GraphQL name the method in the
// body and gRPC names a service method, so they keep normalizeMethodLabel's rule (defaultMethodShape:
// digits, 0x hex, 43 or more of an identifier's characters with a digit). REST, Tendermint RPC and
// any interface not listed name it by URL. Tendermint RPC does either: a request with no body is a
// URI GET named by its path, one with a body is JSON-RPC. The label is written after the name is
// built, with no body to tell them apart, so every unmatched Tendermint RPC name is read as a path:
// a JSON-RPC method the spec does not list, of 16 or more characters, reads {}.
func labelNamesMethodByURL(apiInterface string) bool {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceGraphQL, spectypes.APIInterfaceGrpc:
		return false
	}
	return true
}

// normalizeMethodLabelFor is normalizeMethodLabel for a recorder that knows the request's interface.
// A request that names its method by URL (labelNamesMethodByURL) and matched no api gets
// urlMethodShape, with the route words its chain registered for the interface; any other name is
// normalizeMethodLabel's. The shape is admitted against the same per-spec budget, and is idempotent,
// so recorders that delegate to one another may each normalize it.
//
// A REST request is never a batch, so a REST name that holds batchMethodSeparator is a path like any
// other. A Tendermint RPC name that holds it is a JSON-RPC batch in a body, and keeps its signature.
func (m *SmartRouterMetricsManager) normalizeMethodLabelFor(spec, apiInterface, method string) string {
	if m == nil || !labelNamesMethodByURL(apiInterface) || !strings.HasPrefix(method, defaultMethodPrefix) ||
		method == DefaultMethodOther || !utf8.ValidString(method) {
		return m.normalizeMethodLabel(spec, method)
	}
	if apiInterface != spectypes.APIInterfaceRest && strings.Contains(method, batchMethodSeparator) {
		return m.normalizeMethodLabel(spec, method)
	}
	method = urlMethodShape(method, m.routeWords.of(spec, apiInterface))
	if !m.defaultMethods.admit(spec, method) {
		m.recordDefaultMethodOverflow(spec)
		return DefaultMethodOther
	}
	return method
}

// urlMethodShape replaces each value in an unmatched name given by URL with
// defaultMethodIDPlaceholder (urlValueSegment): /v1/accounts/<address>/transactions becomes
// /v1/accounts/{}/transactions. It splits on "/" whether or not the name opens with one, since
// a Tendermint URI's name has its leading slash dropped (unlisted_method/<value>/x). routeWords is
// the chain's route words on the request's interface.
func urlMethodShape(method string, routeWords map[string]struct{}) string {
	segments := strings.Split(strings.TrimPrefix(method, defaultMethodPrefix), "/")
	reshaped := false
	for i, segment := range segments {
		if urlValueSegment(segment, routeWords) {
			segments[i] = defaultMethodIDPlaceholder
			reshaped = true
		}
	}
	if !reshaped {
		return method
	}
	return defaultMethodPrefix + strings.Join(segments, "/")
}

// urlValueSegment reports whether one segment of a name given by URL is a value: digits, 0x and
// hex, or minURLValueSegmentLen or more characters that are not one of the chain's routeWords.
func urlValueSegment(segment string, routeWords map[string]struct{}) bool {
	if segment == "" || segment == defaultMethodIDPlaceholder {
		return false
	}
	if isAllDigits(segment) {
		return true
	}
	if len(segment) > 2 && (strings.HasPrefix(segment, "0x") || strings.HasPrefix(segment, "0X")) && isHex(segment[2:]) {
		return true
	}
	if utf8.RuneCountInString(segment) < minURLValueSegmentLen {
		return false
	}
	_, isRouteWord := routeWords[segment]
	return !isRouteWord
}

// routeWordRegistry holds each chain's route words per interface: the literal segments its spec
// names in the paths or method names of that interface, which urlMethodShape keeps. A set only
// grows: each registration publishes a new map holding the old words and the new, so a reader holds
// a map nobody writes.
type routeWordRegistry struct {
	lock  sync.RWMutex
	words map[routeWordKey]map[string]struct{} // route words of minURLValueSegmentLen or more characters
}

type routeWordKey struct{ spec, apiInterface string }

func newRouteWordRegistry() *routeWordRegistry {
	return &routeWordRegistry{words: make(map[routeWordKey]map[string]struct{})}
}

// of is spec's route words on apiInterface: nil, which keeps none, when it registered none.
func (r *routeWordRegistry) of(spec, apiInterface string) map[string]struct{} {
	if r == nil {
		return nil
	}
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.words[routeWordKey{spec, apiInterface}]
}

func (r *routeWordRegistry) add(spec, apiInterface string, words []string) {
	key := routeWordKey{spec, apiInterface}
	r.lock.Lock()
	defer r.lock.Unlock()
	existing := r.words[key]
	merged := make(map[string]struct{}, len(existing)+len(words))
	for word := range existing {
		merged[word] = struct{}{}
	}
	for _, word := range words {
		// A shorter word is never replaced by length, so only these need keeping.
		if utf8.RuneCountInString(word) >= minURLValueSegmentLen {
			merged[word] = struct{}{}
		}
	}
	r.words[key] = merged
}

// RegisterRouteWords records spec's route words on apiInterface (chainlib.RouteWords): in the
// method label of a request on that interface that names its method by URL and matched no api, a
// segment of 16 or more characters is kept only when it is one of them, and every other one is
// replaced by {} (MAG-5258). Registering again adds to the words already registered.
func (m *SmartRouterMetricsManager) RegisterRouteWords(spec, apiInterface string, words []string) {
	if m == nil || m.routeWords == nil {
		return
	}
	m.routeWords.add(spec, apiInterface, words)
}
