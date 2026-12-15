package common

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A REST read's reply is read in rulebook Part V's order of checks on top of the router's rows
// (MAG-5254). Each case gives the reply as the sender gives it: the rows' verdict on its status and
// message, then RESTReadVerdict.
func TestRESTReadVerdict_ReadsAReplyInTheChaptersOrder(t *testing.T) {
	cases := []struct {
		name              string
		item              string
		status            int
		message           string
		notTheNodesAnswer bool
		want              *RouterError
	}{
		// Item 2: a 2xx that is not the node's answer is a provider fault, retried and blamed.
		{name: "an HTML page under a 200", item: "2", status: 200, message: "HTML page in place of the node's answer", notTheNodesAnswer: true, want: RouterErrorNodeBadGateway},
		// Item 3: 401, 402, 403 refuse the router, whatever the body.
		{name: "a 401 with a route phrase", item: "3", status: 401, message: "route not found", want: RouterErrorNodeAccessDenied},
		{name: "a 402", item: "3", status: 402, message: "payment required", want: RouterErrorNodeAccessDenied},
		{name: "a 403 saying method not allowed", item: "3", status: 403, message: "method not allowed", want: RouterErrorNodeAccessDenied},
		// Item 4: a bare 409 cannot be served here.
		{name: "a bare 409", item: "4", status: 409, message: "conflict", want: RouterErrorNodeUnrecognizedError},
		// Item 6: other bare 4xx are "cannot serve here", and 407, 426 and 451 follow them.
		{name: "a 418", item: "6", status: 418, message: "I'm a teapot", want: RouterErrorNodeUnrecognizedError},
		{name: "a 421", item: "6", status: 421, message: "misdirected", want: RouterErrorNodeUnrecognizedError},
		{name: "a 407", item: "6", status: 407, message: "proxy authentication required", want: RouterErrorNodeUnrecognizedError},
		{name: "a 426", item: "6", status: 426, message: "upgrade required", want: RouterErrorNodeUnrecognizedError},
		{name: "a 451", item: "6", status: 451, message: "unavailable for legal reasons", want: RouterErrorNodeUnrecognizedError},
		// Item 7: what no row reads is tried elsewhere and not counted.
		{name: "a status past 599", item: "7", status: 600, message: "odd", want: RouterErrorNodeUnrecognizedError},
		// The rows keep what the chapter does not change.
		{name: "a 400 stays the caller's", item: "-", status: 400, message: "bad request", want: RouterErrorUserInvalidRequest},
		{name: "a 404 stays data not held", item: "-", status: 404, message: "not found", want: RouterErrorNodeDataNotHeld},
		{name: "a 405 stays method not allowed", item: "-", status: 405, message: "", want: RouterErrorNodeMethodNotAllowed},
		{name: "a 429 stays a rate limit", item: "-", status: 429, message: "slow down", want: RouterErrorNodeRateLimited},
		{name: "a 500 stays the node's internal error", item: "-", status: 500, message: "", want: RouterErrorNodeInternalError},
		{name: "a 501 stays unimplemented", item: "-", status: 501, message: "", want: RouterErrorNodeUnimplemented},
		{name: "a 507 stays an unlisted server error", item: "-", status: 507, message: "", want: RouterErrorNodeUnlistedServerError},
		{name: "a 409 a chain row reads keeps that row", item: "4", status: 409, message: "Specified block number is larger than the current largest block", want: RouterErrorChainBlockNotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rows := ClassifyReply(ChainFamilyUnknown, spectypes.APIInterfaceRest, c.status, c.message)
			got := RESTReadVerdict(rows, c.status, c.notTheNodesAnswer)
			require.Equal(t, c.want.Name, got.Name, "item %s", c.item)
		})
	}
}

// What the verdicts the chapter adds do: an answer that is not the node's and a redirect blame the
// provider and are retried (C5); a refusal of the router, a bare 409, any other bare 4xx and an unknown
// reply are retried and never blamed or scored (C6, C3).
func TestRESTReadVerdict_FlagsOfTheVerdictsItAdds(t *testing.T) {
	for _, fault := range []*RouterError{RouterErrorNodeBadGateway, RouterErrorNodeURLRefused} {
		require.True(t, fault.Retryable, fault.Name)
		require.True(t, fault.EndpointAtFault(), fault.Name)
	}
	for _, elsewhere := range []*RouterError{RouterErrorNodeAccessDenied, RouterErrorNodeUnrecognizedError} {
		flags := nodeErrorClassificationOf(elsewhere)
		require.True(t, elsewhere.Retryable, elsewhere.Name)
		require.False(t, elsewhere.EndpointAtFault(), elsewhere.Name)
		require.True(t, flags.IsNodeCapability, "%s stays off the availability score", elsewhere.Name)
		require.False(t, flags.IsNonRetryable, elsewhere.Name)
	}
}

// A reply that is not a REST read's keeps the rows' verdict: RESTReadVerdict is called on REST reads
// only, and the registry's REST table, which GraphQL's writes also read, is unchanged.
func TestRESTReadVerdict_TheRESTTableIsUnchanged(t *testing.T) {
	for status, want := range map[int]*RouterError{
		401: RouterErrorNodeAccessDenied,
		407: RouterErrorNodeAccessDenied,
		409: RouterErrorChainTxAlreadyKnown,
		451: RouterErrorNodeAccessDenied,
		418: RouterErrorUnknown,
		302: RouterErrorUnknown,
	} {
		require.Equal(t, want.Name, ClassifyReply(ChainFamilyUnknown, spectypes.APIInterfaceRest, status, "").Name, "HTTP %d", status)
	}
}

// A chain opts in to reading its REST reads' 2xx answers as JSON only by declaring plain_text, an
// empty list included, and a method the list names is exempt (rulebook Part V R-D6, MAG-5254). The
// opt-in does not wait on the spec rows' stage; like the rows, it comes from the bundled specs only.
func TestReadsJSONAnswersOnly_AChainOptsInByDeclaringPlainText(t *testing.T) {
	const declared, declaredEmpty, silent, loaded = "PLAINTEXTCHAIN", "PLAINTEXTEMPTY", "PLAINTEXTNONE", "PLAINTEXTLOADED"
	t.Cleanup(func() {
		for _, chainID := range []string{declared, declaredEmpty, silent, loaded} {
			RegisterChainPlainText(chainID, nil, false)
		}
		SetSpecRowsStage(SpecRowsStageShadow)
	})
	RegisterChainPlainText(declared, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: []string{"GET /blocks/tip/hash"}}, true)
	RegisterChainPlainText(declaredEmpty, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: []string{}}, true)
	RegisterChainPlainText(silent, &spectypes.ErrorsSection{SchemaVersion: 1}, true)
	RegisterChainPlainText(loaded, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: []string{}}, false)

	for _, stage := range SpecRowsStages {
		SetSpecRowsStage(stage)
		require.True(t, ReadsJSONAnswersOnly(declared, "GET /blocks/{height}"), "%s: a method the list does not name", stage)
		require.False(t, ReadsJSONAnswersOnly(declared, "GET /blocks/tip/hash"), "%s: a method the list names", stage)
		require.True(t, ReadsJSONAnswersOnly(declaredEmpty, "GET /blocks/{height}"), "%s: an empty list is an opt-in", stage)
		require.False(t, ReadsJSONAnswersOnly(silent, "GET /blocks/{height}"), "%s: a section without plain_text", stage)
		require.False(t, ReadsJSONAnswersOnly(loaded, "GET /blocks/{height}"), "%s: only the bundled specs opt in", stage)
		require.False(t, ReadsJSONAnswersOnly("NOSUCHCHAIN", "GET /blocks/{height}"), "%s: a chain never registered", stage)
	}

	RegisterChainPlainText(declared, spectypes.RefusedErrorsSection(), true)
	require.False(t, ReadsJSONAnswersOnly(declared, "GET /blocks/{height}"), "a section the boot check refused declares nothing")
}

// The prediction tools read a REST read as the router does (MAG-5254): IsRESTReadMethod is the
// parser's read (no write, no Cosmos SDK broadcast, listed or not), and RESTReadOnTop puts the
// chapter's order on top of the router's rows where no spec row decided.
func TestRESTReadOnTop_PredictsTheRoutersRead(t *testing.T) {
	for method, read := range map[string]bool{
		"GET /blocks/{height}":             true,
		"POST /cosmos/tx/v1beta1/simulate": true,
		"GET /cosmos/tx/v1beta1/txs":       true, // the search by events
		"POST /cosmos/tx/v1beta1/txs":      false,
		"POST /cosmos/tx/v1beta1/txs/":     false,
		"POST /v1/transactions (stateful)": true, // a write only when the spec says so (isWrite)
	} {
		require.Equal(t, read, IsRESTReadMethod(spectypes.APIInterfaceRest, method, false), method)
		require.False(t, IsRESTReadMethod(spectypes.APIInterfaceRest, method, true), "%s as a write", method)
		require.False(t, IsRESTReadMethod(spectypes.APIInterfaceJsonRPC, method, false), "%s on jsonrpc", method)
	}

	record := ErrorRecord{Interface: spectypes.APIInterfaceRest, Status: http.StatusConflict}
	rows := Verdict{Stage: StageRouterRows, RouterError: RouterErrorChainTxAlreadyKnown}
	require.Equal(t, RouterErrorNodeUnrecognizedError, RESTReadOnTop(rows, record, ReplyContext{RESTRead: true}).RouterError, "a read's bare 409")
	require.Equal(t, RouterErrorChainTxAlreadyKnown, RESTReadOnTop(rows, record, ReplyContext{IsWrite: true}).RouterError, "a write's")
	byRow := Verdict{Stage: StageSpecRow, Row: &spectypes.ErrorRow{ID: "x.conflict"}, RouterError: RouterErrorChainTxAlreadyKnown}
	require.Equal(t, RouterErrorChainTxAlreadyKnown, RESTReadOnTop(byRow, record, ReplyContext{RESTRead: true}).RouterError, "a spec row's verdict stands")
	grpc := ErrorRecord{Interface: spectypes.APIInterfaceGrpc, Status: http.StatusConflict}
	require.Equal(t, RouterErrorChainTxAlreadyKnown, RESTReadOnTop(rows, grpc, ReplyContext{RESTRead: true}).RouterError, "another interface's")
}
