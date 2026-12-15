package common

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A gateway that refuses a request for rate on an open WebSocket connection, or inside a 200,
// has no HTTP status to say so with: it mirrors the 429 into the JSON-RPC error body. The
// JSON-RPC table must read that body as the rate limit it is (MAG-4165) — the same verdict an
// HTTP 429 gets: retryable, rate-limited, not the endpoint's fault.
func TestJSONRPC_RateLimitBodyIsRateLimited(t *testing.T) {
	cases := []struct {
		name    string
		code    int
		message string
	}{
		{"mirrored HTTP code with its reason phrase", 429, "Too Many Requests"},
		{"mirrored HTTP code with a vendor message", 429, "Your app has exceeded its capacity"},
		{"reason phrase under a generic server code", -32000, "Too many requests, please slow down"},
		{"reason phrase, mixed case, no code", 0, "TOO MANY REQUESTS"},
		{"rate limit text, pre-existing row", -32000, "rate limit exceeded"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, tc.code, tc.message)
			require.Same(t, RouterErrorNodeRateLimited, got)
			require.True(t, got.SubCategory.IsRateLimit())
			require.True(t, got.Retryable)
		})
	}
}

// The new rows must not widen into verdicts that already exist: a request-shape limit stays a
// non-retryable limit, Solana's -32005 stays its health signal, a standard code still wins over
// the message, and a -32000 body with neither the code nor the phrase keeps its generic
// server-error verdict. A chain family with no table of its own reads the same generic row.
func TestJSONRPC_RateLimitBodyRowsStayNarrow(t *testing.T) {
	require.Same(t, RouterErrorNodeLimitExceeded, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32005, "Limit exceeded"))
	require.Same(t, RouterErrorNodeSolanaUnhealthy, ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, -32005, "Node is behind by 100 slots"))
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32603, "Too Many Requests"))
	require.Same(t, RouterErrorNodeServerError, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32000, "request limit reached"))
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyUnknown, TransportJsonRPC, 429, "Too Many Requests"))
}

// The two wording rows stay on a client relay until the release that ships MAG-5248 items 2 and 3
// (MAG-5487): "rate limit" and "too many requests" anywhere in a node's message are a rate limit on
// every chain, as before. A vendor that words its limit so and has no row of its own is held off,
// not scored or blamed: Tatum's -16429 "Too many requests to upstream", and EVM providers' -32000
// "Rate limit exceeded" and "Request rate limits have been exceeded".
func TestJSONRPC_RateLimitWordingIsARateLimitUntilMAG5248(t *testing.T) {
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -16429, "Too many requests to upstream"))
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32000, "Rate limit exceeded"))
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, -32000, "Request rate limits have been exceeded"))
	for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyUnknown} {
		for _, code := range []int{-32000, 0} {
			for _, message := range []string{"rate limit exceeded", "Rate limit reached for requests", "Too many requests, please slow down", "TOO MANY REQUESTS"} {
				require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, family, TransportJsonRPC, code, message), "family %d, code %d, %q", family, code, message)
			}
		}
	}
}

// A node's "enhance_your_calm" is no rate limit: that HTTP/2 signal is the transport's, read by the
// connection rows from Go's own error (MAG-5487). The words change nothing: the error is what its
// code with any other text is.
func TestJSONRPC_ANodesEnhanceYourCalmIsNoRateLimit(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyUnknown} {
		for _, code := range []int{-32000, 0} {
			got := ClassifyError(nil, family, TransportJsonRPC, code, "enhance_your_calm")
			require.Same(t, ClassifyError(nil, family, TransportJsonRPC, code, "something went wrong"), got, "family %d, code %d", family, code)
			require.False(t, got.IsRateLimited(), "family %d, code %d", family, code)
		}
	}
}

// What else decides a rate limit on JSON-RPC: a chain's own row (XRPL tooBusy) and the HTTP status.
func TestJSONRPC_RateLimitStillDecidedByChainRowAndStatus(t *testing.T) {
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyXRP, TransportJsonRPC, 0, "tooBusy"))
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 0, "HTTP 429: rate limit exceeded"))
}

// proxyd, in front of many public OP-stack and Base endpoints, refuses a caller over its limit with
// -32016 "over rate limit" or -32017 "sender is over rate limit" inside an HTTP 200, also as a batch
// element or a WebSocket message, which carry no code. On EVM chains its sentence is a rate limit.
// While the wording rows stand they read it first, on every chain; its own row, read on EVM chains
// only (Solana owns -32016) and anchored at the start of the message, decides once they go
// (MAG-5248), so the row itself is checked here (MAG-5487).
func TestJSONRPC_ProxydOverRateLimitIsAnEVMRateLimit(t *testing.T) {
	sentences := []struct {
		code    int
		message string
	}{
		{-32016, "over rate limit"},
		{-32017, "sender is over rate limit"},
		{0, "over rate limit"},
		{0, "sender is over rate limit"},
		{0, "HTTP 200: over rate limit"},
	}
	for _, tc := range sentences {
		got := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, tc.code, tc.message)
		require.Same(t, RouterErrorNodeRateLimited, got, "EVM, code %d, %q", tc.code, tc.message)
	}

	var row *familyScopedMatcher
	for _, mapping := range genericErrorMappings[TransportJsonRPC] {
		if scoped, ok := mapping.Matcher.(familyScopedMatcher); ok && scoped.Matches(0, "over rate limit") {
			require.Same(t, RouterErrorNodeRateLimited, mapping.RouterError)
			row = &scoped
		}
	}
	require.NotNil(t, row, "proxyd's own row")
	require.Equal(t, []ChainFamily{ChainFamilyEVM}, row.families, "read on EVM chains only")
	for _, tc := range sentences {
		require.True(t, row.Matches(tc.code, tc.message), "code %d, %q", tc.code, tc.message)
	}
	for _, message := range []string{"the sender is over rate limit", "user over rate limit"} {
		require.False(t, row.Matches(0, message), "%q is not proxyd's sentence", message)
	}
}

// Providers that refuse a caller over its limit inside an HTTP 200 under a code of their own: Ankr's
// -32090 "Too many requests", and QuickNode's -32007 "<n>/second request limit reached". The code and
// the provider's sentence decide together, on any chain whose own rows leave the code alone. Either
// alone is no rate limit: -32090 is also the router's own refusal (MAG-5247), and Solana's -32007 is
// its family's ledger jump (MAG-5487). While the wording rows stand, Ankr's sentence is read by them
// first.
func TestJSONRPC_ProviderRateLimitCodesAreRateLimits(t *testing.T) {
	for _, tc := range []struct {
		code    int
		message string
	}{
		{-32090, "Too many requests"},
		{-32090, "too many requests, please slow down"},
		{-32007, "50/second request limit reached"},
		{-32007, "15/second request limit reached - reduce calls per second or upgrade your account"},
	} {
		for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilyCosmosSDK, ChainFamilyUnknown} {
			got := ClassifyError(nil, family, TransportJsonRPC, tc.code, tc.message)
			require.Same(t, RouterErrorNodeRateLimited, got, "family %d, code %d, %q", family, tc.code, tc.message)
			require.False(t, got.EndpointAtFault(), "family %d, code %d, %q", family, tc.code, tc.message)
		}
	}
	for _, tc := range []struct {
		code    int
		message string
	}{
		{-32090, "request refused: the batch is over the router's limit"},
		{-32090, ""},
		{-32007, "Slot 1234 was skipped, or missing due to ledger jump to recent snapshot"},
		{0, "50/second request limit reached"},
		{-32000, "50/second request limit reached"},
	} {
		got := ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, tc.code, tc.message)
		require.False(t, got.IsRateLimited(), "code %d, %q: %s", tc.code, tc.message, got.Name)
	}
	require.Same(t, RouterErrorChainSolanaLedgerJump, ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, -32007, "50/second request limit reached"),
		"Solana's -32007 is decided by its family's rows")
}

// RateLimitWording is the wording the router's own head and block-hash reads take where no row named
// the error (chainlib.RateLimitedErrorBody): "rate limit" or "too many requests", in any case,
// anywhere in the message. HTTP/2's ENHANCE_YOUR_CALM is a transport signal, never a node's words
// (MAG-5487).
func TestRateLimitWording(t *testing.T) {
	for _, message := range []string{"rate limit exceeded", "Rate limit reached for requests", "Too many requests", "TOO MANY REQUESTS", "sender is over rate limit"} {
		require.True(t, RateLimitWording(message), message)
	}
	for _, message := range []string{"", "50/second request limit reached", "enhance_your_calm", "ratelimit", "limit exceeded", "execution reverted"} {
		require.False(t, RateLimitWording(message), message)
	}
}

// A batch reply carries no one code, so a batch is a rate limit when every element is one by its own
// code and message: the 429 a gateway mirrors into each, or a provider's row (MAG-5487). A batch with
// an answer, another error, or an element with no integer code in it is not.
func TestJSONRPCBatchRateLimit(t *testing.T) {
	element := func(code int, message string) string {
		return `{"jsonrpc":"2.0","id":1,"error":{"code":` + strconv.Itoa(code) + `,"message":"` + message + `"}}`
	}
	batch := func(elements ...string) []byte { return []byte("[" + strings.Join(elements, ",") + "]") }
	for _, tc := range []struct {
		name   string
		family ChainFamily
		status int
		body   []byte
		want   *RouterError
	}{
		{"every element a mirrored 429", ChainFamilyEVM, 200, batch(element(429, "Your app has exceeded its capacity"), element(429, "Your app has exceeded its capacity")), RouterErrorNodeRateLimited},
		{"every element Ankr's refusal", ChainFamilyEVM, 200, batch(element(-32090, "Too many requests"), element(-32090, "Too many requests")), RouterErrorNodeRateLimited},
		{"QuickNode's and a mirrored 429", ChainFamilyUnknown, 200, batch(element(-32007, "50/second request limit reached"), element(429, "Too Many Requests")), RouterErrorNodeRateLimited},
		{"under a 4xx, read as the sender reads it", ChainFamilyEVM, 400, batch(element(429, "Your app has exceeded its capacity")), RouterErrorNodeRateLimited},
		{"wording, while the wording rows stand", ChainFamilyEVM, 200, batch(element(-32000, "rate limit exceeded"), element(-32000, "Too many requests")), RouterErrorNodeRateLimited},
		{"one element answered", ChainFamilyEVM, 200, batch(element(429, "Too Many Requests"), `{"jsonrpc":"2.0","id":2,"result":"0x1"}`), nil},
		{"one element another error", ChainFamilyEVM, 200, batch(element(429, "Too Many Requests"), element(-32601, "method not found")), nil},
		{"elements with no code", ChainFamilyEVM, 200, []byte(`[{"jsonrpc":"2.0","id":1,"error":{"message":"Your app has exceeded its capacity"}}]`), nil},
		{"a request-shape limit is not retryable", ChainFamilyEVM, 200, batch(element(-32005, "Limit exceeded")), nil},
		{"Solana's -32007 is its ledger jump", ChainFamilySolana, 200, batch(element(-32007, "50/second request limit reached")), nil},
		{"an empty batch", ChainFamilyEVM, 200, []byte(`[]`), nil},
		{"a single reply is no batch", ChainFamilyEVM, 200, []byte(element(429, "Too Many Requests")), nil},
		{"a body that is not JSON", ChainFamilyEVM, 200, []byte(`[{"jsonrpc"`), nil},
	} {
		require.Same(t, tc.want, JSONRPCBatchRateLimit(tc.family, "jsonrpc", tc.status, tc.body), tc.name)
	}
}
