package common

import (
	"fmt"
	"maps"
	"regexp/syntax"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRESTStatusRows pins the verdict for every REST status the router can meet, as documented in
// docs/ERROR-REGISTRY-DESIGN.md section 9:
// which registry code it maps to, whether it is retried on another provider, and whether the
// endpoint is blamed. A status missing from the REST table falls to "unknown", which retries AND
// scores the endpoint, so every row here is deliberate.
func TestRESTStatusRows(t *testing.T) {
	type verdict struct {
		code      *RouterError
		retryable bool
		atFault   bool
		dataScope bool
	}
	userError := verdict{RouterErrorUserInvalidRequest, false, false, false}
	// retryable, and NOT at fault: another provider can serve it, and the endpoint that refused
	// answered truthfully about its own configuration.
	accessDenied := verdict{RouterErrorNodeAccessDenied, true, false, false}
	unlistedServerError := verdict{RouterErrorNodeUnlistedServerError, true, true, false}
	cases := map[int]verdict{
		400: userError,
		401: accessDenied,
		402: accessDenied,
		403: accessDenied,
		404: {RouterErrorNodeDataNotHeld, true, false, true},
		// MAG-2771: this front end's refusal, retried on another provider, unblamed.
		405: {RouterErrorNodeMethodNotAllowed, true, false, false},
		406: userError,
		407: accessDenied,
		408: {RouterErrorNodeServiceUnavailable, true, true, false},
		409: {RouterErrorChainTxAlreadyKnown, false, false, false},
		410: {RouterErrorChainStatePruned, true, false, true},
		411: userError,
		412: userError,
		413: {RouterErrorUserRequestTooLarge, false, false, false},
		414: userError,
		415: userError,
		416: userError,
		417: userError,
		422: {RouterErrorUserInvalidParams, false, false, false},
		426: accessDenied,
		428: userError,
		429: {RouterErrorNodeRateLimited, true, false, false},
		431: userError,
		451: accessDenied,
		501: {RouterErrorNodeUnimplemented, true, false, false},
		// The 5xx half. Absent before, which is where the interesting behaviour lives: 500 and 503
		// are what ServerErrorIsNodeReply hands back to the client, and they are the two statuses
		// whose blame the REST message rows above can override.
		500: {RouterErrorNodeInternalError, true, true, false},
		502: {RouterErrorNodeBadGateway, true, true, false},
		503: {RouterErrorNodeServiceUnavailable, true, true, false},
		504: {RouterErrorNodeGatewayTimeout, true, true, false},
		520: {RouterErrorNodeServerError, true, true, false},
		524: {RouterErrorNodeGatewayTimeout, true, true, false},
		// A 5xx no row names is a provider fault too (MAG-5490): it was UNKNOWN_ERROR.
		505: unlistedServerError, 506: unlistedServerError, 507: unlistedServerError, 508: unlistedServerError,
		509: unlistedServerError, 510: unlistedServerError, 511: unlistedServerError, 528: unlistedServerError,
		529: unlistedServerError, 531: unlistedServerError, 599: unlistedServerError,
	}
	for status, want := range cases {
		t.Run(fmt.Sprintf("REST %d", status), func(t *testing.T) {
			got := ClassifyError(nil, ChainFamilyUnknown, TransportREST, status, fmt.Sprintf("HTTP %d", status))
			require.Same(t, want.code, got, "REST %d maps to %s", status, got.Name)
			require.Equal(t, want.retryable, got.Retryable, "retryable")
			require.Equal(t, want.atFault, got.EndpointAtFault(), "endpoint at fault")
			require.Equal(t, want.dataScope, got.SubCategory.IsDataScope(), "data scope")
		})
	}

	// The status decides, never a status number in the node's own text (MAG-5490): the row for a 5xx
	// no status row names comes before the rows that read a status out of the message, so a 529
	// whose message opens with another status is still the provider fault, not a rate limit.
	t.Run("REST 529 saying 429 Too Many Requests", func(t *testing.T) {
		got := ClassifyError(nil, ChainFamilyUnknown, TransportREST, 529, "429 Too Many Requests")
		require.Same(t, RouterErrorNodeUnlistedServerError, got, "REST 529 maps to %s", got.Name)
		require.False(t, got.IsRateLimited(), "not a rate limit")
	})
}

// TestRESTStatusRowsDoNotReachOtherTransports: the REST rows must not change JSON-RPC or gRPC.
// The JSON-RPC sender prefixes "HTTP <status>: " to the message of a non-2xx reply, which is the
// string a shared HTTPStatusContains row would match, so that is what is asserted here. JSON-RPC
// reads its own status rows (jsonRPCStatusMessageMappings, MAG-5248 item 6), not REST's.
func TestRESTStatusRowsDoNotReachOtherTransports(t *testing.T) {
	grpcUnchanged := map[int]*RouterError{
		400: RouterErrorUnknown, 402: RouterErrorUnknown, 403: RouterErrorUnknown, 406: RouterErrorUnknown,
		407: RouterErrorUnknown, 408: RouterErrorUnknown, 409: RouterErrorUnknown, 410: RouterErrorUnknown,
		422: RouterErrorUnknown, 451: RouterErrorUnknown,
		401: RouterErrorNodeUnauthorized, 404: RouterErrorNodeEndpointNotFound,
		505: RouterErrorUnknown, 599: RouterErrorUnknown,
	}
	jsonRPC := map[int]*RouterError{
		400: RouterErrorNodeUnrecognizedError, 402: RouterErrorNodeAccessDenied, 403: RouterErrorNodeAccessDenied,
		406: RouterErrorNodeUnrecognizedError, 407: RouterErrorNodeUnrecognizedError, 408: RouterErrorNodeServiceUnavailable,
		409: RouterErrorNodeUnrecognizedError, 410: RouterErrorNodeUnrecognizedError, 422: RouterErrorNodeUnrecognizedError,
		451: RouterErrorNodeUnrecognizedError, 401: RouterErrorNodeUnauthorized, 404: RouterErrorNodeEndpointNotFound,
		505: RouterErrorNodeUnlistedServerError, 599: RouterErrorNodeUnlistedServerError,
	}
	for status, want := range grpcUnchanged {
		msg := fmt.Sprintf("HTTP %d: malformed JSON-RPC response: body is not valid JSON", status)
		require.Same(t, jsonRPC[status], ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, status, msg), "JSON-RPC %d", status)
		require.Same(t, want, ClassifyError(nil, ChainFamilyUnknown, TransportGRPC, status, msg), "gRPC %d", status)
	}
}

// TestRESTBeyondHeadIsRetryable: a 400 that says "the block you asked for is beyond my head" is a
// lagging node, not a bad request. The three real bodies (probed 2026-09-27) must classify as
// block-not-found — retryable, data-scope — on the chains whose node software sends them, while
// every other 400 stays a user error.
func TestRESTBeyondHeadIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		family ChainFamily
		body   string
	}{
		{ChainFamilySubstrate, "Specified block number is larger than the current largest block. The largest known block number is 21144972."}, // Substrate sidecar
		{ChainFamilyCosmosSDK, "requested block height is bigger then the chain length"},                                                       // Cosmos gRPC-gateway
		{ChainFamilyEVM, "requested block height is bigger then the chain length"},                                                             // CANTO's Cosmos gRPC-gateway
		{ChainFamilyEVM, "Unknown Block"}, // EOS: nodeos unknown_block_exception
	} {
		got := ClassifyError(nil, tc.family, TransportREST, 400, tc.body)
		require.Same(t, RouterErrorChainBlockNotFound, got, "%s: %s", tc.family, tc.body)
		require.True(t, got.Retryable)
		require.False(t, got.EndpointAtFault())
		require.True(t, got.SubCategory.IsDataScope())
	}
	require.Same(t, RouterErrorUserInvalidRequest,
		ClassifyError(nil, ChainFamilySubstrate, TransportREST, 400, "The request you sent was invalid in some way."),
		"any other 400 stays a user error")
}

// TestRESTUnmappedStatusIsUnknownAndScored pins the documented default for a status with no row:
// unknown, retried, and — because UNKNOWN_ERROR carries none of the four excusing subcategories —
// scored by the availability gate. Every row in TestRESTStatusRows is a deliberate departure from
// this, so the default itself has to be pinned or "deliberate" means nothing.
func TestRESTUnmappedStatusIsUnknownAndScored(t *testing.T) {
	for _, status := range []int{304, 418, 421, 423} {
		got := ClassifyError(nil, ChainFamilyUnknown, TransportREST, status, fmt.Sprintf("HTTP %d", status))
		require.Same(t, RouterErrorUnknown, got, "REST %d", status)
		require.True(t, got.Retryable, "REST %d is retried", status)
		require.False(t, got.EndpointAtFault(), "REST %d does not blame the endpoint", status)
		require.False(t, got.SubCategory.IsDataScope(), "REST %d is not excused by the availability gate", status)
		require.False(t, got.SubCategory.IsNodeCapability(), "REST %d is not excused by the availability gate", status)
	}
}

// A 5xx no row names may have reached the node, as UNKNOWN_ERROR did, so a write answered with one
// stays unclear and a JSON body under one is not served as the node's reply (MAG-5490). A listed 5xx
// keeps its own verdict: 501 is a node refusal, not a fault.
func TestRESTUnlistedServerErrorMayHaveReachedTheNode(t *testing.T) {
	for _, status := range []int{505, 511, 599} {
		got := ClassifyError(nil, ChainFamilyUnknown, TransportREST, status, "")
		require.Same(t, RouterErrorNodeUnlistedServerError, got, "REST %d", status)
		require.True(t, got.MayHaveReachedNode, "REST %d", status)
	}
	require.Same(t, RouterErrorNodeUnimplemented, ClassifyError(nil, ChainFamilyUnknown, TransportREST, 501, ""))
	// The pruned-height row is the Cosmos gateway's, so it reads a Cosmos chain's reply (MAG-5253).
	require.Same(t, RouterErrorChainStatePruned, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, "height 5 is not available, lowest height is 10"),
		"a row on the body still decides before the status")
}

// TestRESTRouteRefusalTextIsReadByItsStatus: a body that names a missing route or a disallowed
// method has no row of its own on REST, so its status decides it. A row on the body still
// decides before the status (TestRESTUnlistedServerErrorMayHaveReachedTheNode), but none reads these
// words.
func TestRESTRouteRefusalTextIsReadByItsStatus(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   *RouterError
	}{
		{404, "route not found", RouterErrorNodeDataNotHeld},
		{404, `{"message":"endpoint not found"}`, RouterErrorNodeDataNotHeld},
		{500, "route not found", RouterErrorNodeInternalError},
		{500, `{"message":"method not allowed"}`, RouterErrorNodeInternalError},
		{400, `{"message":"method not allowed"}`, RouterErrorUserInvalidRequest},
		{400, "route not found", RouterErrorUserInvalidRequest},
		{400, `{"message":"endpoint not found"}`, RouterErrorUserInvalidRequest},
		{405, "route not found", RouterErrorNodeMethodNotAllowed},
		{405, `{"message":"method not allowed"}`, RouterErrorNodeMethodNotAllowed},
		{403, "route not found", RouterErrorNodeAccessDenied},
		{422, `{"ok":false,"error":"path not found"}`, RouterErrorUserInvalidParams},
		// and a body with nothing specific reads the same
		{400, `{"message":"The request you sent was invalid in some way."}`, RouterErrorUserInvalidRequest},
		{403, `<!DOCTYPE html><html>blocked</html>`, RouterErrorNodeAccessDenied},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%d %.28s", tc.status, tc.body), func(t *testing.T) {
			require.Same(t, tc.want, ClassifyError(nil, ChainFamilyUnknown, TransportREST, tc.status, tc.body))
		})
	}

	// What each verdict does with the request and the endpoint.
	notHeld := ClassifyError(nil, ChainFamilyUnknown, TransportREST, 404, "route not found")
	require.True(t, notHeld.Retryable, "a 404 is asked of another provider")
	require.False(t, notHeld.EndpointAtFault(), "and does not blame the endpoint")
	internal := ClassifyError(nil, ChainFamilyUnknown, TransportREST, 500, "route not found")
	require.True(t, internal.Retryable, "a 500 is asked of another provider")
	require.True(t, internal.EndpointAtFault(), "and blames the endpoint")
	require.False(t, ClassifyError(nil, ChainFamilyUnknown, TransportREST, 400, "route not found").Retryable,
		"a 400 is the caller's: not asked again")
}

// TestRESTUnknownBlockIsGatedOnThe400: "unknown block" is two common English words, and on REST the
// matcher is fed the raw response body, so ungated it classified anything containing them as
// block-not-found — retryable, data-scope, endpoint never scored. A multi-chain gateway answering
// 500 "unknown blockchain id" was never blamed for it. The row is EOS's, which imports ETH1 and so
// is EVM.
func TestRESTUnknownBlockIsGatedOnThe400(t *testing.T) {
	// nodeos's own 400 still classifies.
	got := ClassifyError(nil, ChainFamilyEVM, TransportREST, 400, "Unknown Block")
	require.Same(t, RouterErrorChainBlockNotFound, got)
	require.True(t, got.SubCategory.IsDataScope())

	// the same words under any other status do not.
	for _, status := range []int{200, 404, 500, 503} {
		got := ClassifyError(nil, ChainFamilyEVM, TransportREST, status, `{"error":"unknown blockchain id"}`)
		require.NotSame(t, RouterErrorChainBlockNotFound, got,
			"REST %d must not be read as block-not-found just because the body says \"unknown block\"", status)
	}
	// and a 500 with those words stays the endpoint's fault.
	require.True(t, ClassifyError(nil, ChainFamilyEVM, TransportREST, 500, `{"error":"unknown blockchain id"}`).EndpointAtFault())
}

// TestREST500ThatIsReallyTheCallersAnswer: Cosmos, nodeos, MultiversX and the Substrate sidecar all
// answer a CALLER's mistake, or "I do not hold that", with a 500 (rest-blockchain-errors-research.md
// finding 3). Left to the generic 500 row those were NODE_INTERNAL_ERROR — at fault — so a customer
// polling for an unmined transaction, or asking for a pruned height, walked the endpoint's
// consecutive-refusal counter to the disable threshold. Bodies are the live probes of 2026-09-27.
func TestREST500ThatIsReallyTheCallersAnswer(t *testing.T) {
	cases := []struct {
		name   string
		family ChainFamily
		body   string
		want   *RouterError
	}{
		{"Cosmos pruned height", ChainFamilyCosmosSDK, `{"code":2,"message":"height 1 is not available, lowest height is 25280088","details":[]}`, RouterErrorChainStatePruned},
		{"Cosmos malformed address", ChainFamilyCosmosSDK, `{"code":2,"message":"decoding bech32 failed: invalid character not part of charset: 111","details":[]}`, RouterErrorUserInvalidParams},
		{"Sidecar unknown block hash", ChainFamilySubstrate, `{"code":500,"message":"Unable to retrieve header and parent from supplied hash"}`, RouterErrorChainBlockNotFound},
		{"MultiversX tx not found", ChainFamilyMultiversX, `{"data":null,"error":"transaction not found","code":"internal_issue"}`, RouterErrorChainTxNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyError(nil, tc.family, TransportREST, 500, tc.body)
			require.Same(t, tc.want, got)
			require.False(t, got.EndpointAtFault(), "the caller's mistake is not the endpoint's fault")
		})
	}

	// A 500 the router cannot read as the caller's answer STAYS the endpoint's fault — the point of
	// gating each row on a probed body rather than excusing every 500.
	for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilySubstrate, ChainFamilyEVM, ChainFamilyMultiversX, ChainFamilyUnknown} {
		for _, body := range []string{"", "<html>500 Internal Server Error</html>", `{"message":"database connection lost"}`} {
			got := ClassifyError(nil, family, TransportREST, 500, body)
			require.Same(t, RouterErrorNodeInternalError, got, "%s, body %q", family, body)
			require.True(t, got.EndpointAtFault(), "%s, body %q", family, body)
		}
	}
}

// TestRESTNodeSoftwareRowsStayWithTheirChains: what one node software writes in a REST error body
// classifies the chains that run it, and no other family (MAG-5253). Every other family's REST reply
// with the same body is read by the generic table, which no longer carries the row, and the owning
// family's JSON-RPC and gRPC errors are read exactly as any chain's are. A chain with no family
// keeps every node software's rows, as every chain had them before.
func TestRESTNodeSoftwareRowsStayWithTheirChains(t *testing.T) {
	// CANTO's REST interface is a Cosmos gRPC-gateway and EOS's is nodeos; both import ETH1 first,
	// so both are EVM.
	cosmosGateway := []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM}
	cases := []struct {
		name   string
		owners []ChainFamily
		status int
		body   string
		want   *RouterError
	}{
		// The beyond-head rows read the node's sentence at the start of the message (restNodeSentence),
		// so their cases are the message the REST reader takes from the body.
		{"Sidecar beyond head", []ChainFamily{ChainFamilySubstrate}, 400, "Specified block number is larger than the current largest block. The largest known block number is 21144972.", RouterErrorChainBlockNotFound},
		{"Sidecar unknown block hash", []ChainFamily{ChainFamilySubstrate}, 500, `{"code":500,"message":"Unable to retrieve header and parent from supplied hash"}`, RouterErrorChainBlockNotFound},
		{"Cosmos gateway beyond head", cosmosGateway, 400, "requested block height is bigger then the chain length", RouterErrorChainBlockNotFound},
		{"Cosmos gateway pruned height", cosmosGateway, 500, `{"code":2,"message":"height 1 is not available, lowest height is 25280088","details":[]}`, RouterErrorChainStatePruned},
		{"Cosmos gateway malformed address", cosmosGateway, 500, `{"code":2,"message":"decoding bech32 failed: invalid character not part of charset: 111","details":[]}`, RouterErrorUserInvalidParams},
		{"Cosmos gateway decode refusal", cosmosGateway, 500, celestiaGatewayDecodeRefusal, RouterErrorChainTxRejected},
		{"nodeos unknown block", []ChainFamily{ChainFamilyEVM}, 400, "Unknown Block", RouterErrorChainBlockNotFound},
		{"MultiversX tx not found", []ChainFamily{ChainFamilyMultiversX}, 500, `{"data":null,"error":"transaction not found","code":"internal_issue"}`, RouterErrorChainTxNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			owners := append([]ChainFamily{ChainFamilyUnknown}, tc.owners...)
			for _, family := range everyChainFamily() {
				generic := genericVerdict(family, TransportREST, tc.status, tc.body)
				require.NotSame(t, tc.want, generic, "%s: the generic REST table no longer carries the row", family)
				got := ClassifyError(nil, family, TransportREST, tc.status, tc.body)
				if slices.Contains(owners, family) {
					require.Same(t, tc.want, got, "%s's REST interface runs this node software, or may", family)
					for _, transport := range []TransportType{TransportJsonRPC, TransportGRPC} {
						require.Same(t, genericVerdict(family, transport, tc.status, tc.body),
							ClassifyError(nil, family, transport, tc.status, tc.body),
							"%s's %s errors do not see a REST body's row", family, transport)
					}
				} else {
					require.Same(t, generic, got, "%s's REST interface is read by the generic table", family)
				}
			}
		})
	}
}

// everyChainFamily is the chain with no family and every family a chain can be: each family
// declared with a name, each family a root spec gives its chains (rootChainFamilies), and each
// family a row is keyed by. Ranging the constants up to one of them would stop at whichever was
// declared last when the loop was written, and skip any family declared after it.
func everyChainFamily() []ChainFamily {
	set := map[ChainFamily]bool{ChainFamilyUnknown: true}
	for family := ChainFamily(0); family.String() != fmt.Sprintf("ChainFamily(%d)", int(family)); family++ {
		set[family] = true
	}
	for _, family := range rootChainFamilies {
		set[family] = true
	}
	for family := range chainErrorMappings {
		set[family] = true
	}
	for family := range chainInterfaceErrorMappings {
		set[family] = true
	}
	families := slices.Collect(maps.Keys(set))
	slices.Sort(families)
	return families
}

// genericVerdict is how a chain of family reads a reply when no chain row reads it: the generic
// table of its transport as that chain reads it (genericVerdictIn, ClassifyError's step 2), else
// UNKNOWN_ERROR.
func genericVerdict(family ChainFamily, transport TransportType, status int, message string) *RouterError {
	if verdict := genericVerdictIn(FamilyScope(family), transport, 0, status, message, strings.ToLower(message), applicationText(message)); verdict != nil {
		return verdict
	}
	return RouterErrorUnknown
}

// A family's own rows decide before its REST chain rows (MAG-5253): ClassifyError reads the
// family's list, then the rows keyed by its interface, then the generic table. CosmosSDK is the one
// family with both lists. No reply is known to hold a phrase from each, so each message here joins
// one of the family's phrases to one of its gateway's. Each phrase alone is read by its own row, so
// the message reaches both lists, and the family's row must decide.
func TestAFamilysOwnRowsDecideBeforeItsRESTChainRows(t *testing.T) {
	var both []ChainFamily
	for family, byTransport := range chainInterfaceErrorMappings {
		if _, own := chainErrorMappings[family]; own && len(byTransport[TransportREST]) > 0 {
			both = append(both, family)
		}
	}
	require.ElementsMatch(t, []ChainFamily{ChainFamilyCosmosSDK}, both,
		"a family now has its own rows and REST chain rows: add its phrases below")

	type phrase struct {
		text string
		want *RouterError
	}
	own := []phrase{
		{"account sequence mismatch, expected 7, got 6", RouterErrorChainInvalidSequence},
		{"insufficient fees; got: 1uatom required: 2uatom", RouterErrorChainInsufficientFee},
		{"account not found", RouterErrorChainAccountNotFound},
	}
	gateway := []phrase{
		{"requested block height is bigger then the chain length", RouterErrorChainBlockNotFound},
		{"height 1 is not available, lowest height is 25280088", RouterErrorChainStatePruned},
		{"decoding bech32 failed: invalid character not part of charset: 111", RouterErrorUserInvalidParams},
	}
	// Two of the gateway's rows are gated on a 500; the others read any status.
	const status = 500
	classify := func(message string) *RouterError {
		return ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, status, message)
	}
	for _, o := range own {
		require.Same(t, o.want, classify(o.text), "%q alone", o.text)
	}
	for _, g := range gateway {
		require.Same(t, g.want, classify(g.text), "%q alone", g.text)
		for _, o := range own {
			for _, message := range []string{o.text + ": " + g.text, g.text + ": " + o.text} {
				require.Same(t, o.want, classify(message), "%q", message)
			}
		}
	}
}

// TestRESTChainRowsByChain is MAG-5253's two tests, by chain id as the router resolves it. A sidecar
// "beyond head" reply on Polkadot Asset Hub is still read as behind after the move. CANTO's gateway
// and EOS's nodeos keep their rows through ETH1, which makes both EVM. And no EVM row reads Hedera's
// REST replies, though Hedera is EVM too: through ClassifyError, each is read as the generic table
// reads it. An EVM row written for JSON-RPC replies cannot read one from the interface tier, which
// is REST's only (TestChainInterfaceRowsAreRESTOnly), and a family-wide one is caught by
// TestFamilyWideRowsLeaveAnotherNodeSoftwaresRESTReplies.
func TestRESTChainRowsByChain(t *testing.T) {
	// Imports as lava-specs (main cdc2c91) declares them.
	RegisterChainFamilies(specsImporting(map[string][]string{
		"ETH1": nil, "IBC": nil, "TENDERMINT": nil, "COSMOSSDK45DEP": nil, "POLKADOTASSETHUB": nil,
		"COSMOSSDK": {"IBC", "TENDERMINT"},
		"CANTO":     {"ETH1", "COSMOSSDK", "COSMOSSDK45DEP"},
		"EOS":       {"ETH1"}, "EOST": {"EOS"},
		"HEDERA": {"ETH1"},
	}))
	classify := func(chainID string, status int, body string) *RouterError {
		return ClassifyError(nil, GetChainFamilyOrDefault(chainID), TransportREST, status, body)
	}

	sidecarBehind := "Specified block number is larger than the current largest block. The largest known block number is 21144972." // the reader's message
	require.Same(t, RouterErrorChainBlockNotFound, classify("POLKADOTASSETHUB", 400, sidecarBehind))

	cosmosPruned := `{"code":2,"message":"height 1 is not available, lowest height is 25280088","details":[]}`
	require.Same(t, RouterErrorChainStatePruned, classify("CANTO", 500, cosmosPruned))
	for _, chainID := range []string{"EOS", "EOST"} {
		require.Same(t, RouterErrorChainBlockNotFound, classify(chainID, 400, "Unknown Block"), chainID)
	}

	require.Equal(t, ChainFamilyEVM, GetChainFamilyOrDefault("HEDERA"))
	for _, r := range otherNodeSoftwareRESTReplies[ChainFamilyEVM] {
		if !strings.HasPrefix(r.software, "HEDERA") {
			continue
		}
		for _, text := range r.texts() {
			require.Same(t, genericVerdict(ChainFamilyEVM, TransportREST, r.status, text), classify("HEDERA", r.status, text),
				"no EVM row reads %s's REST reply %q", r.software, text)
		}
	}
}

// nodeSoftwareRESTReply is a REST reply one of a family's chains gets from node software other than
// the one its family-wide rows are written for.
type nodeSoftwareRESTReply struct {
	software string
	status   int
	body     string
	message  string // the text the REST reader takes from the body; "" when it reads the body
	// owned: the family's own REST rows are written for this software (chainInterfaceErrorMappings),
	// so a row of that tier reading the reply is by design.
	owned bool
}

// texts are the forms a row may be given for the reply: the body, and the reader's message bare and
// behind the "HTTP <status>: " prefix the JSON-RPC sender puts on a non-2xx reply's message.
func (r nodeSoftwareRESTReply) texts() []string {
	texts := []string{r.body}
	if r.message != "" {
		texts = append(texts, r.message, fmt.Sprintf("HTTP %d: %s", r.status, r.message))
	}
	return texts
}

// otherNodeSoftwareRESTReplies are, per family, REST replies its chains get from other node software:
// EVM's HEDERA (the mirror node), ETHBEACON (a beacon node), EOS (nodeos) and CANTO (the Cosmos
// gRPC-gateway); Stellar's XLM (Horizon); Bitcoin's (Blockdaemon's Universal API, the REST interface
// lava-specs gives BTC, which the other Bitcoin specs import). The bodies are the ones the reply
// readers' tests use (restMessage_test.go, rest_status_rows_test.go). The Universal API's are the
// example in Blockdaemon's FAQ, the 404 its block endpoint answers in production, and the title that
// endpoint documents for a 400. A broadcast the Universal API relays carries bitcoind's own words,
// which the Bitcoin rows are written for, so none is listed.
var otherNodeSoftwareRESTReplies = map[ChainFamily][]nodeSoftwareRESTReply{
	ChainFamilyEVM: {
		{software: "HEDERA's mirror node", status: 404, body: `{"_status":{"messages":[{"message":"Not found"}]}}`, message: "Not found"},
		{software: "HEDERA's mirror node", status: 400, body: `{"_status":{"messages":[{"message":"Invalid parameter: account.id"}]}}`, message: "Invalid parameter: account.id"},
		{software: "HEDERA's mirror node", status: 400, body: `{"_status":{"messages":[{"message":"CONTRACT_REVERT_EXECUTED","detail":"","data":"0x"}]}}`, message: "CONTRACT_REVERT_EXECUTED"},
		{software: "ETHBEACON's beacon node", status: 404, body: `{"code":404,"message":"NOT_FOUND: beacon block at slot 9","stacktraces":[]}`, message: "NOT_FOUND: beacon block at slot 9"},
		{software: "ETHBEACON's beacon node", status: 400, body: `{"code":400,"message":"BAD_REQUEST: Invalid block ID: head2","stacktraces":[]}`, message: "BAD_REQUEST: Invalid block ID: head2"},
		{software: "EOS's nodeos", status: 400, body: `{"code":400,"message":"Unknown Block","error":{"code":3100002,"name":"unknown_block_exception","what":"Unknown block","details":[]}}`, message: "Unknown Block", owned: true},
		{software: "EOS's nodeos", status: 500, body: `{"code":500,"message":"Internal Service Error","error":{"code":3040005,"name":"expired_tx_exception","what":"Expired Transaction","details":[]}}`, message: "Internal Service Error", owned: true},
		{software: "CANTO's Cosmos gateway", status: 500, body: `{"code":2,"message":"height 1 is not available, lowest height is 25280088","details":[]}`, message: "height 1 is not available, lowest height is 25280088", owned: true},
		{software: "CANTO's Cosmos gateway", status: 400, body: `{"code":3,"message":"requested block height is bigger then the chain length","details":[]}`, message: "requested block height is bigger then the chain length", owned: true},
	},
	ChainFamilyStellar: {
		{software: "XLM's Horizon", status: 404, body: `{"type":"https://stellar.org/horizon-errors/not_found","title":"Resource Missing","status":404}`},
		{software: "XLM's Horizon", status: 400, body: `{"type":"https://stellar.org/horizon-errors/transaction_failed","status":400,"extras":{"result_codes":{"transaction":"tx_bad_seq"}}}`},
		{software: "XLM's Horizon", status: 410, body: `{"type":"https://stellar.org/horizon-errors/before_history","status":410}`},
		{software: "XLM's Horizon", status: 400, body: `{"tx_status":"ERROR","error_result_xdr":"AAAA","hash":"0367"}`},
	},
	ChainFamilyBitcoin: {
		{software: "Blockdaemon's Universal API", status: 500, body: `{"type":"internal-server-error","code":16393,"title":"Internal Server Error","status":500,"detail":"An unexpected error occurred."}`},
		{software: "Blockdaemon's Universal API", status: 400, body: `{"title":"Invalid Block Identifier","status":400}`},
		{software: "Blockdaemon's Universal API", status: 404, body: `{"type":"not-found","code":16388,"title":"Not Found","status":404,"detail":"The requested resource has not been found"}`},
	},
}

// TestFamilyWideRowsLeaveAnotherNodeSoftwaresRESTReplies guards what keying by interface protects
// (MAG-5253). A row in chainErrorMappings reads every reply of its family, on every interface. Some
// families' chains serve REST through node software other than the one such a row is written for
// (otherNodeSoftwareRESTReplies). No family-wide row may read one of their replies, and a reply from
// software the family has no REST rows for is read, through ClassifyError, as the generic table
// reads it: no row of either tier reads it. EVM has no family-wide rows today, so for EVM only the
// second half checks anything; it covers EVM's REST rows (nodeos and the gateway) against the mirror
// node's and the beacon node's replies.
func TestFamilyWideRowsLeaveAnotherNodeSoftwaresRESTReplies(t *testing.T) {
	for family, replies := range otherNodeSoftwareRESTReplies {
		for _, r := range replies {
			for _, text := range r.texts() {
				lowered := strings.ToLower(text)
				for i, mapping := range chainErrorMappings[family] {
					if matchMapping(mapping.Matcher, r.status, text, lowered) {
						t.Errorf("chainErrorMappings[%s][%d] (%+v -> %s) reads %s's REST reply %q (status %d). A family-wide row "+
							"reads every interface of the family. Move it to the generic table of the transport it was written "+
							"for, scoped with onlyOn(<matcher>, %s) (onlyWhereEVMJSONRPC for the EVM node software's words), "+
							"where it keeps its place after that table's refusal and code rows. The JSON-RPC table also reads "+
							"Tendermint RPC replies (tendermintrpc folds into JSON-RPC), so there the row reads those of its "+
							"chains too, CANTO's for an EVM row: write it in its node software's own shape (anchored, or gated "+
							"on the node's code). Do not move it into chainInterfaceErrorMappings unless it is a REST body's "+
							"row: that tier is REST's only and runs ahead of the generic table (MAG-5253)",
							family, i, mapping.Matcher, mapping.RouterError.Name, r.software, text, r.status, family)
					}
				}
				if !r.owned {
					require.Same(t, genericVerdict(family, TransportREST, r.status, text), ClassifyError(nil, family, TransportREST, r.status, text),
						"%s: no row reads %s's REST reply %q", family, r.software, text)
				}
			}
		}
	}
}

// The interface tier is REST's only (MAG-5253). It runs ahead of the generic table, so a row there
// reads a reply before the generic table's broadcast-refusal rows do. A broad EVM row keyed there to
// JSON-RPC, the row MAG-5253's second test describes, read a CANTO Tendermint RPC refused
// broadcast's log ("... not found") as CHAIN_TX_NOT_FOUND, which is retried, where the refusal's code
// makes it CHAIN_ACCOUNT_NOT_FOUND, which is not. CANTO is EVM.
func TestChainInterfaceRowsAreRESTOnly(t *testing.T) {
	for family, byTransport := range chainInterfaceErrorMappings {
		for transport := range byTransport {
			require.Equal(t, TransportREST, transport,
				"chainInterfaceErrorMappings[%s] has a %s list, but the tier is REST's only. A row written for one node software's "+
					"%s replies belongs in the generic table of that transport, scoped to the chains that run it (onlyOn, or "+
					"onlyWhereEVMJSONRPC for the EVM node software's words), in its node software's own shape: the JSON-RPC "+
					"table also reads Tendermint RPC replies", family, transport, transport)
		}
	}

	refusal := CosmosTxRefusalMessage("sdk", 9, "account canto1qyqszqgpqyqszqgpqyqszqgpqyqszqgp not found")
	require.Same(t, RouterErrorChainAccountNotFound, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 200, refusal),
		"the refusal's code decides")
	row := errorMapping{MessageContains("not found"), RouterErrorChainTxNotFound}
	require.True(t, matchMapping(row.Matcher, 200, refusal, strings.ToLower(refusal)), "the row reads the refusal's log")
	evmJSONRPCRow := map[ChainFamily]map[TransportType][]errorMapping{ChainFamilyEVM: {TransportJsonRPC: {row}}}
	verdict, _ := chainInterfaceVerdict(evmJSONRPCRow, ChainFamilyEVM, TransportJsonRPC, 200, refusal, strings.ToLower(refusal), false)
	require.Nil(t, verdict, "but a row keyed to JSON-RPC decides no JSON-RPC reply")
}

// TestRESTChainRowsLeaveARefusedBroadcastToItsCode: a refused broadcast's message carries the
// node's log, which is free text, and a REST chain row may read words anywhere in a message. So the
// broadcast-refusal rows run ahead of every family's REST chain rows (chainInterfaceVerdict), as
// they open the generic REST table, and a refusal is read by its code (MAG-5253). The test walks
// every row of every list, the no-family fallback included, puts the text the row reads into a
// Cosmos and a Tron refusal, and expects the refusal's verdict at no status, at 200 (how a refusal
// comes) and at the status the row is gated on. Without the refusal rows ahead of the chain rows,
// CANTO's refused broadcast (CANTO is EVM) whose log held the words of a row that reads them
// anywhere was read by that row.
func TestRESTChainRowsLeaveARefusedBroadcastToItsCode(t *testing.T) {
	families := slices.Collect(maps.Keys(chainInterfaceErrorMappings))
	require.Contains(t, families, ChainFamilyUnknown)
	for family, transports := range chainInterfaceErrorMappings {
		for i, row := range transports[TransportREST] {
			text, code, ok := rowSample(row.Matcher)
			require.True(t, ok, "%s REST chain row %d (%+v): no sample text for its matcher; teach rowSample its kind", family, i, row.Matcher)
			statuses := []int{0, 200}
			if code != 0 {
				statuses = append(statuses, code)
				require.True(t, row.Matcher.Matches(code, text), "%s REST chain row %d reads its sample %q at %d", family, i, text, code)
			} else {
				require.True(t, row.Matcher.Matches(400, text), "%s REST chain row %d reads its sample %q", family, i, text)
			}
			for _, message := range []string{CosmosTxRefusalMessage("sdk", 2, text), TronTxRefusalMessage("SIGERROR", text)} {
				for _, status := range statuses {
					want := refusalVerdict(status, message)
					require.NotNil(t, want, "the refusal rows read %q", message)
					require.Same(t, want, ClassifyError(nil, family, TransportREST, status, message),
						"%s, status %d: a refusal carrying row %d's text %q", family, status, i, text)
				}
			}
		}
	}
}

// refusalVerdict is how the broadcast-refusal rows read a message, or nil when none does.
func refusalVerdict(status int, message string) *RouterError {
	lowered := strings.ToLower(message)
	for _, mapping := range restRefusalRows {
		if matchMapping(mapping.Matcher, status, message, lowered) {
			return mapping.RouterError
		}
	}
	return nil
}

// rowSample is a text the matcher reads, and the status it is gated on (0 when it reads any). A
// regex row's text is built from its pattern: the first branch of each alternation, no optional
// part, one of each repeated part.
func rowSample(matcher ErrorMatcher) (text string, code int, ok bool) {
	switch m := matcher.(type) {
	case messageContainsMatcher:
		return m.substring, 0, true
	case codeAndMessageMatcher:
		return m.substring, m.code, true
	case messageRegexMatcher:
		parsed, err := syntax.Parse(m.re.String(), syntax.Perl)
		if err != nil {
			return "", 0, false
		}
		return regexSample(parsed), 0, true
	case cometBFTRelayedSentenceMatcher:
		parsed, err := syntax.Parse(m.re.String(), syntax.Perl)
		if err != nil {
			return "", 0, false
		}
		return regexSample(parsed), m.codes[0], true
	case codeAndMessageRegexMatcher:
		parsed, err := syntax.Parse(m.re.String(), syntax.Perl)
		if err != nil {
			return "", 0, false
		}
		return regexSample(parsed), m.code, true
	}
	return "", 0, false
}

func regexSample(re *syntax.Regexp) string {
	switch re.Op {
	case syntax.OpLiteral:
		return string(re.Rune)
	case syntax.OpConcat:
		var b strings.Builder
		for _, sub := range re.Sub {
			b.WriteString(regexSample(sub))
		}
		return b.String()
	case syntax.OpCapture, syntax.OpPlus, syntax.OpAlternate:
		return regexSample(re.Sub[0])
	case syntax.OpRepeat:
		return strings.Repeat(regexSample(re.Sub[0]), re.Min)
	case syntax.OpCharClass:
		return string(re.Rune[0])
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		return "x"
	}
	return "" // an empty match, an anchor, a word boundary, or an optional or starred part
}

// TestRESTAccessDeniedIsRetriedButNotBlamed is the registry half of the endpoint-disable fix: a 401
// or 403 is retried on another provider, and the refusing endpoint keeps its health. See
// RouterErrorNodeAccessDenied for what blaming it cost.
func TestRESTAccessDeniedIsRetriedButNotBlamed(t *testing.T) {
	for _, status := range []int{401, 402, 403, 407, 426, 451} {
		got := ClassifyError(nil, ChainFamilyUnknown, TransportREST, status, fmt.Sprintf("HTTP %d", status))
		require.Same(t, RouterErrorNodeAccessDenied, got, "REST %d", status)
		require.True(t, got.Retryable, "REST %d is retried elsewhere", status)
		require.False(t, got.EndpointAtFault(), "REST %d does not blame the endpoint", status)
		require.True(t, got.SubCategory.IsNodeCapability(), "REST %d carries the capability label", status)
		require.False(t, got.SubCategory.IsUnsupportedMethod(),
			"REST %d must NOT carry unsupported-method, which would hard-stop the retry", status)
	}
}

// An application's own text takes no verdict about the node in step 1b either, as in the family's
// rows and the generic table (applicationText). No REST chain row speaks for the node today, but the
// broadcast-refusal rows step 1b runs ahead of them do: Tron's SERVER_BUSY (a rate limit) and
// NO_CONNECTION. No REST reply carries an application's text, so the text here is made to reach the
// SERVER_BUSY row, joined as a batch element is; and a table with a chain row that blames the node
// shows the skip reaches the chain rows too.
func TestRESTChainRowsGiveAnApplicationsTextNoVerdictAboutTheNode(t *testing.T) {
	refusal := TronTxRefusalMessage("SERVER_BUSY", "server busy")
	require.Same(t, RouterErrorNodeRateLimited, ClassifyError(nil, ChainFamilyUnknown, TransportREST, 200, refusal),
		"the refusal alone speaks for the node")
	text := refusal + ",-," + ABCIQueryFailureMessage("sdk", 5, "insufficient funds")
	require.True(t, applicationText(text))
	for family := range chainInterfaceErrorMappings {
		got := ClassifyError(nil, family, TransportREST, 200, text)
		require.False(t, speaksForTheNode(got), "%s: an application's text took %s", family, got.Name)
	}

	for family, transports := range chainInterfaceErrorMappings {
		for _, row := range transports[TransportREST] {
			require.False(t, speaksForTheNode(row.RouterError), "%s: a REST chain row speaks for the node (%s); give it a case here through ClassifyError", family, row.RouterError.Name)
		}
	}
	blamed := ABCIQueryFailureMessage("sdk", 5, "node unavailable")
	blames := map[ChainFamily]map[TransportType][]errorMapping{
		ChainFamilyCosmosSDK: {TransportREST: {{CodeAndMessage(500, "node unavailable"), RouterErrorNodeInternalError}}},
	}
	lowered := strings.ToLower(blamed)
	verdict, _ := chainInterfaceVerdict(blames, ChainFamilyCosmosSDK, TransportREST, 500, blamed, lowered, false)
	require.Same(t, RouterErrorNodeInternalError, verdict, "the row reads the node's own text")
	verdict, _ = chainInterfaceVerdict(blames, ChainFamilyCosmosSDK, TransportREST, 500, blamed, lowered, true)
	require.Nil(t, verdict, "and skips an application's")
}

// After a family's REST chain rows, which run behind the broadcast-refusal rows, ClassifyErrorIn reads
// the generic REST table from past its first len(restRefusalRows) rows. Those must be the refusal
// rows, in both tables a chain can read (genericErrorMappingsFor), or a row would be skipped unread.
func TestTheGenericRESTTableOpensWithTheRefusalRowsStep1bRuns(t *testing.T) {
	for _, scope := range []ChainScope{FamilyScope(ChainFamilyEVM), FamilyScope(ChainFamilyCosmosSDK)} {
		table := genericErrorMappingsFor(scope)[TransportREST]
		require.GreaterOrEqual(t, len(table), len(restRefusalRows))
		for i, refusal := range restRefusalRows {
			require.Equal(t, refusal, table[i], "serves EVM JSON-RPC %t: row %d", scope.ServesEVMJSONRPC, i)
		}
	}
}

// CometBFT's answer to a query GetTxsEvent hands on may quote the query (cometBFTRelayedRequestRESTRows),
// so on every chain that reads it no REST chain row reads the quote: an answer whose quoted query holds
// any REST chain row's words keeps its verdict, the caller's, and is not asked again. On a chain with no
// family that holds for the Sidecar's and MultiversX's rows too, which read words anywhere in a 500's
// message.
func TestRESTChainRowsLeaveAGetTxsEventAnswerToItsRows(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM, ChainFamilyUnknown} {
		for owner, transports := range chainInterfaceErrorMappings {
			for i, row := range transports[TransportREST] {
				text, _, ok := rowSample(row.Matcher)
				require.True(t, ok, "%s REST chain row %d (%+v): no sample text for its matcher; teach rowSample its kind", owner, i, row.Matcher)
				answer := "failed to search for txs: compile tx.memo = '" + text + "': invalid op/arg combination (=, string)"
				got := ClassifyError(nil, family, TransportREST, 500, answer)
				require.Same(t, RouterErrorUserInvalidParams, got, "%s: an answer quoting %s REST chain row %d's text %q", family, owner, i, text)
				require.False(t, got.Retryable, "%s: %q", family, answer)
			}
		}
	}
}

// nodeos writes one fixed message for an unknown block, so the row reads that message whole, in any
// case, where restNodeSentence reads a node's sentence, and under the 400 nodeos sends with it. A 400
// whose message holds the words inside other text is not nodeos's and keeps the generic 400's verdict,
// the caller's, not asked again; under another status the status decides. EVM and a chain with no
// family are the two that read the row.
func TestRESTUnknownBlockIsNodeosWholeMessage(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilyUnknown} {
		for _, text := range []string{"Unknown Block", "unknown block", "UNKNOWN BLOCK"} {
			require.Same(t, RouterErrorChainBlockNotFound, ClassifyError(nil, family, TransportREST, 400, text), "family %d: %q", family, text)
		}
		for _, text := range []string{"x Unknown Block", "Unknown Block x", "Unknown Block\n", "HTTP 400: x unknown block", `parsing "unknown block": invalid syntax`} {
			got := ClassifyError(nil, family, TransportREST, 400, text)
			require.Same(t, RouterErrorUserInvalidRequest, got, "family %d: %q", family, text)
			require.False(t, got.Retryable, "family %d: %q is the caller's", family, text)
		}
		require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, family, TransportREST, 500, "Unknown Block"), "family %d: a 500 is read by its status", family)
	}
}
