package common

import (
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A provider's reply to a REST read is read in the order of checks of rulebook Part V §3.1 to §3.5
// (MAG-5254). The router's rows read it first, as on every interface: the chain's rows, then the REST
// table and its bare status rows (ClassifyErrorIn). RESTReadVerdict then puts the chapter's rules for
// a read on top of what they found. A write keeps the rows' verdict: what a write's reply proves about
// the transaction is the write outcome's to read.
//
// GraphQL reads its replies by its own rows (MAG-5121) and never comes here, though the registry
// files it under the REST transport.

// RESTStatusRefusesRouter reports whether an HTTP status is the provider refusing the router itself,
// its key, plan or address (rulebook class C6): 401, 402 and 403. The status decides, whatever the
// body says: a gateway's refusal page can carry any text, a route phrase included.
func RESTStatusRefusesRouter(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusPaymentRequired || status == http.StatusForbidden
}

// RESTReadVerdict is the verdict of a provider's reply to a REST read, with HTTP status status, whose
// rows gave it rowsVerdict (nil or RouterErrorUnknown when no row read it). notTheNodesAnswer says the
// reply is a 2xx that is not the node's answer at all (RestMessage.IsNotTheNodesAnswer). In order:
//
//   - a 2xx that is not the node's answer (a body that is not valid JSON, such as a CDN's or a WAF's
//     HTML page, on a chain that reads its answers as JSON only, ReadsJSONAnswersOnly): a provider
//     fault (C5), as GraphQL's P4 reads a reply that is not GraphQL. Another provider is asked, and
//     the fault counts against this one only once another provider answered the same request;
//   - 401, 402, 403: the provider refuses the router (C6), whatever a row made of the body. Another
//     provider is asked; this one is not blamed;
//   - a bare 409 (the REST table's "transaction already known"): cannot serve here (C3) on a read.
//     Another provider is asked;
//   - 407, 426 and 451 under the REST table's "access denied", and every reply no row reads (a 4xx
//     the table does not name, anything unknown): cannot serve here (C3), and unknown replies are
//     tried on another provider without being counted against this one.
//
// The last two give NODE_UNRECOGNIZED_ERROR: retried and not blamed, as GraphQL's bare 4xx and unknown
// replies are (statusTableVerdict). A 429 stays the rows' rate limit (the prefix, ClassifyPrefix). A
// redirect never comes here: the REST sender follows one to the configured url's own site, and ends
// the attempt on any other with no answer (NODE_URL_REFUSED).
func RESTReadVerdict(rowsVerdict *RouterError, status int, notTheNodesAnswer bool) *RouterError {
	switch {
	case notTheNodesAnswer:
		return RouterErrorNodeBadGateway
	case RESTStatusRefusesRouter(status):
		return RouterErrorNodeAccessDenied
	case status == http.StatusConflict && rowsVerdict == RouterErrorChainTxAlreadyKnown,
		restBareTableAccessDenied(status) && rowsVerdict == RouterErrorNodeAccessDenied,
		rowsVerdict == nil || rowsVerdict == RouterErrorUnknown:
		return RouterErrorNodeUnrecognizedError
	}
	return rowsVerdict
}

// CosmosRESTBroadcastPath is Cosmos SDK's REST transaction broadcast, a POST. A GET of the same path
// is the search by events. A POST to it is a broadcast whether the spec lists it as a write or not
// (rpcInterfaceMessages.RestMessage.Broadcast, MAG-5326).
const CosmosRESTBroadcastPath = "/cosmos/tx/v1beta1/txs"

// IsRESTReadMethod reports whether a REST api, named as a row's methods name one (ErrorRowMethod,
// "VERB name"), is a read as the REST parser reads it (rpcInterfaceMessages.RestMessage.IsRead):
// not a write (isWrite: the spec marks it stateful) and not Cosmos SDK's broadcast, which a spec may
// not list as one. Any other interface's method is no REST read. The prediction tools (the family
// check, the generated row tests) set ReplyContext.RESTRead from it.
func IsRESTReadMethod(apiInterface, method string, isWrite bool) bool {
	return apiInterface == spectypes.APIInterfaceRest && !isWrite &&
		strings.TrimSuffix(method, "/") != http.MethodPost+" "+CosmosRESTBroadcastPath
}

// RESTReadOnTop is verdict as the router finally reads a REST read's reply (MAG-5254): where no spec
// row decided it, the chapter's order on top of the router's rows (RESTReadVerdict), as the REST
// sender and the results manager apply it. A reply a spec row decided keeps that row's verdict, as
// an acting row does (ChainErrorPolicy.ActingVerdict), and any other reply's verdict is unchanged. A
// prediction is of an error reply, never of a 2xx that is not the node's answer. The prediction
// tools read their verdicts through it, so they predict what the router does.
func RESTReadOnTop(verdict Verdict, record ErrorRecord, ctx ReplyContext) Verdict {
	if !ctx.RESTRead || record.Interface != spectypes.APIInterfaceRest || verdict.Row != nil {
		return verdict
	}
	verdict.RouterError = RESTReadVerdict(verdict.RouterError, record.Status, false)
	return verdict
}

// restBareTableAccessDenied reports the statuses the REST table files as the provider refusing the
// router but the bare table reads as any other 4xx (rulebook Part V Appendix C row 21): 407 (the
// proxy asks for credentials), 426 (another protocol) and 451 (not served for legal reasons). Each
// says this provider cannot serve the request, not that it refuses the router's key.
func restBareTableAccessDenied(status int) bool {
	return status == http.StatusProxyAuthRequired || status == http.StatusUpgradeRequired || status == http.StatusUnavailableForLegalReasons
}

// A chain opts in to reading its REST reads' and writes' 2xx replies as JSON only by declaring
// plain_text in its spec's errors section, an empty list included (rulebook Part V R-D6; MAG-5254
// for a read, MAG-6260 for a write; spectypes.ErrorsSection.DeclaresPlainText). A method the list
// names keeps any 2xx body as its answer. A chain that declares nothing keeps every 2xx body as a
// read's answer, an HTML page included: some chains serve stored documents, HTML among them, and
// only the chain's list can say which reads those are. It keeps a write's empty or plain-text 2xx as
// the answer too: the normal success of some chains' writes (Ethereum Beacon, Algorand's async
// submit, Esplora, Arweave). A write's HTML page is never its answer, on any chain
// (rpcInterfaceMessages.RestWriteReplyIsHTMLPage). The opt-in does not wait on the spec rows' rollout stage, which reads node errors
// only: these replies were answers until now. As the rows do, it acts only when every spec source is
// pinned (PRD §5.4).

var (
	chainPlainTextLists        atomic.Pointer[map[string][]string]
	chainPlainTextListsWriteMu sync.Mutex
)

// RegisterChainPlainText records chainID's opt-in from its effective errors section: the methods its
// plain_text names, where the section declares one and came from pinned sources (mayAct,
// staticspec.SpecCatalog.RowsMayAct). Any other section, nil included, clears it. The map is copied
// on write, like the chains' policies.
func RegisterChainPlainText(chainID string, section *spectypes.ErrorsSection, mayAct bool) {
	chainPlainTextListsWriteMu.Lock()
	defer chainPlainTextListsWriteMu.Unlock()
	next := map[string][]string{}
	if current := chainPlainTextLists.Load(); current != nil {
		for id, methods := range *current {
			next[id] = methods
		}
	}
	if mayAct && section.DeclaresPlainText() {
		next[chainID] = append(make([]string, 0, len(section.PlainText)), section.PlainText...)
	} else {
		delete(next, chainID)
	}
	chainPlainTextLists.Store(&next)
}

// ReadsJSONAnswersOnly reports whether a 2xx reply to chainID's REST method, a read or a write
// (ErrorRowMethod: "GET /path", "POST /path"), is its answer only when it is valid JSON: the chain
// declared plain_text (RegisterChainPlainText), and the list does not name the method.
func ReadsJSONAnswersOnly(chainID, method string) bool {
	registered := chainPlainTextLists.Load()
	if registered == nil {
		return false
	}
	methods, declared := (*registered)[chainID]
	return declared && !slices.Contains(methods, method)
}
