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
// that matches no api often still names one: a GET to an api the spec serves over POST, or a path
// the spec does not list under a route it does. Kept by name, two such requests to two of the
// spec's apis keep two rows. Any other segment this long becomes defaultMethodIDPlaceholder,
// whatever its characters, so two methods the spec does not list share a row when they differ only
// in such a segment. A shorter segment is kept unless it is digits, or 0x and hex: the threshold
// is the rule's, and relay_end, which withholds such a name whole, has none.
const minURLValueSegmentLen = 16

// methodNamedByURL reports whether name, a request's api name on apiInterface, is one the request
// gave by URL, which decides the rule its label follows. Only REST, whose every request names its
// api by its path, so its name is one path, never a batch. Every other interface keeps main's rule
// (normalizeBodyNamedMethodLabel): JSON-RPC and GraphQL name the method in the body, gRPC names a
// service method, and Tendermint RPC, whose URI GET also names its method by URL, gives that
// method the same api name a JSON-RPC body gives it ("Default-unlisted_method/x"). That name is the
// client's Router-User-Request-Type and the usage record's api_method too, so a label rule that
// needs to know the request came by URL may not read it from the name: a JSON-RPC body can write
// any name, "/x" as a batch's first method included (MAG-5258).
func methodNamedByURL(apiInterface string) bool {
	return apiInterface == spectypes.APIInterfaceRest
}

// cutsUnlistedMethodLabel reports whether an unlisted method's label on apiInterface is cut to
// maxUnlistedMethodLabelBytes. Part I line 904 cuts it everywhere but REST and Tendermint URI, where
// it is Default-REDACTED. A REST name follows urlMethodShape instead, so REST is the one interface
// left out here. Tendermint RPC is cut, whichever form named the method:
//   - A JSON-RPC body (POST or WebSocket) is the "elsewhere" line 904 cuts.
//   - A URI GET never reaches here on smartrouter_requests_outcome_total. The router marks a
//     Tendermint request with no body as named by URL (requestNamedByURL in rpcsmartrouter), and that
//     family writes such an unlisted name Default-REDACTED (RelayMetrics.MethodWithheld), as Part I
//     line 687 says of the request counter.
//   - On the families that keep main's name (smartrouter_customer_requests_total, the per-endpoint
//     families) a URI name keeps main's shape. It is cut too: the name is the same as a body's
//     (methodNamedByURL), and main left it as long as the path.
func cutsUnlistedMethodLabel(apiInterface string) bool {
	return apiInterface != spectypes.APIInterfaceRest
}

// normalizeMethodLabelFor is the method label of a recorder's name, which every recorder reads with
// the request's interface. An unmatched name the request gave by URL (methodNamedByURL) gets
// urlMethodShape, with the route words its chain registered for the interface: such a name is one
// path, never a batch, whatever it holds ("&" included). Any other name is
// normalizeBodyNamedMethodLabel's: a body's name, a batch's signature, a listed api, an unlisted
// one cut where cutsUnlistedMethodLabel says. The shape is admitted against the same per-spec
// budget, and is idempotent, so recorders that delegate to one another may each normalize it.
func (m *SmartRouterMetricsManager) normalizeMethodLabelFor(spec, apiInterface, method string) string {
	if m == nil || !methodNamedByURL(apiInterface) || !strings.HasPrefix(method, defaultMethodPrefix) ||
		method == DefaultMethodOther {
		return m.normalizeBodyNamedLabel(spec, method, cutsUnlistedMethodLabel(apiInterface))
	}
	if !utf8.ValidString(method) {
		// A label value must be valid UTF-8 (a percent-encoded byte such as %FF decodes into the
		// name). The name is still one path, not a batch, whatever it holds, so it goes to the
		// overflow bucket of an unmatched name before admission and spends no budget.
		m.recordDefaultMethodOverflow(spec)
		return DefaultMethodOther
	}
	method = urlMethodShape(method, m.routeWords.of(spec, apiInterface))
	if !m.defaultMethods.admit(spec, method) {
		m.recordDefaultMethodOverflow(spec)
		return DefaultMethodOther
	}
	return method
}

// observeBatchSizeFor is observeBatchSize for a recorder that knows the request's interface: a name
// the request gave by URL is never a batch, whatever it holds, so it is never observed.
func (m *SmartRouterMetricsManager) observeBatchSizeFor(spec, apiInterface, method string) {
	if methodNamedByURL(apiInterface) {
		return
	}
	m.observeBatchSize(spec, apiInterface, method)
}

// urlMethodShape replaces each value in an unmatched name given by URL with
// defaultMethodIDPlaceholder (urlValueSegment): /v1/accounts/<address>/transactions becomes
// /v1/accounts/{}/transactions. routeWords is the chain's route words on the request's interface.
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
// method label of a request on that interface that gave its method by URL (REST) and matched no
// api, a segment of 16 or more characters is kept only when it is one of them, and every other one
// is replaced by {} (MAG-5258). Registering again adds to the words already registered.
func (m *SmartRouterMetricsManager) RegisterRouteWords(spec, apiInterface string, words []string) {
	if m == nil || m.routeWords == nil {
		return
	}
	m.routeWords.add(spec, apiInterface, words)
}
