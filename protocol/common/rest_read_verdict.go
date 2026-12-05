package common

import "net/http"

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
//   - a 2xx that is not the node's answer (an HTML page from a CDN or a WAF in front of the node, or
//     a body that is not JSON where the chain's list reads only JSON): a provider fault (C5). Another
//     provider is asked, and this one is blamed, as GraphQL's P4 does with a reply that is not
//     GraphQL;
//   - 401, 402, 403: the provider refuses the router (C6), whatever a row made of the body. Another
//     provider is asked; this one is not blamed;
//   - 1xx, 3xx: a provider fault (C5). The router does not follow a redirect, so a provider url that
//     answers with one does not serve the interface as configured;
//   - a bare 409 (the REST table's "transaction already known"): cannot serve here (C3) on a read.
//     Another provider is asked;
//   - 407, 426 and 451 under the REST table's "access denied", and every reply no row reads (a 4xx
//     the table does not name, anything unknown): cannot serve here (C3), and unknown replies are
//     tried on another provider without being counted against this one.
//
// The last two give NODE_UNRECOGNIZED_ERROR: retried and not blamed, as GraphQL's bare 4xx and unknown
// replies are (statusTableVerdict). A 429 stays the rows' rate limit (the prefix, ClassifyPrefix).
func RESTReadVerdict(rowsVerdict *RouterError, status int, notTheNodesAnswer bool) *RouterError {
	switch {
	case notTheNodesAnswer:
		return RouterErrorNodeBadGateway
	case RESTStatusRefusesRouter(status):
		return RouterErrorNodeAccessDenied
	case (status >= 100 && status < 200) || (status >= 300 && status < 400):
		return RouterErrorNodeURLRefused
	case status == http.StatusConflict && rowsVerdict == RouterErrorChainTxAlreadyKnown,
		restBareTableAccessDenied(status) && rowsVerdict == RouterErrorNodeAccessDenied,
		rowsVerdict == nil || rowsVerdict == RouterErrorUnknown:
		return RouterErrorNodeUnrecognizedError
	}
	return rowsVerdict
}

// restBareTableAccessDenied reports the statuses the REST table files as the provider refusing the
// router but the bare table reads as any other 4xx (rulebook Part V Appendix C row 21): 407 (the
// proxy asks for credentials), 426 (another protocol) and 451 (not served for legal reasons). Each
// says this provider cannot serve the request, not that it refuses the router's key.
func restBareTableAccessDenied(status int) bool {
	return status == http.StatusProxyAuthRequired || status == http.StatusUpgradeRequired || status == http.StatusUnavailableForLegalReasons
}
