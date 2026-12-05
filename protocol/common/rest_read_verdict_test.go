package common

import (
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
		// Item 8: a redirect is a provider fault.
		{name: "a 302", item: "8", status: 302, message: "Found", want: RouterErrorNodeURLRefused},
		{name: "a 308", item: "8", status: 308, message: "", want: RouterErrorNodeURLRefused},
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

// A chain's 2xx answers to a REST read are JSON only where its spec rows act on reads, except on the
// methods its plain_text names (rulebook Part V R-D6, MAG-5254 item 2).
func TestChainErrorPolicy_ReadsJSONAnswersOnly(t *testing.T) {
	section := &spectypes.ErrorsSection{
		SchemaVersion: 1, PlainText: []string{"GET /blocks/tip/hash"},
		Rows: []*spectypes.ErrorRow{rowOf(t, `{"id":"chainx.gone","interface":"rest","contains":"gone","class":"C3","reason":"not_found"}`)},
	}
	bundled := NewChainErrorPolicy("CHAINX", section, true)
	loaded := NewChainErrorPolicy("CHAINX", section, false)
	t.Cleanup(func() { SetSpecRowsStage(SpecRowsStageShadow) })

	SetSpecRowsStage(SpecRowsStageShadow)
	require.False(t, bundled.ReadsJSONAnswersOnly("GET /blocks/1"), "rows counted, not acting: today's reading")

	for _, stage := range []SpecRowsStage{SpecRowsStageReads, SpecRowsStageAll} {
		SetSpecRowsStage(stage)
		require.True(t, bundled.ReadsJSONAnswersOnly("GET /blocks/1"), "%s: a method plain_text does not name", stage)
		require.False(t, bundled.ReadsJSONAnswersOnly("GET /blocks/tip/hash"), "%s: a plain_text method", stage)
		require.False(t, loaded.ReadsJSONAnswersOnly("GET /blocks/1"), "%s: only a bundled policy acts", stage)
	}
	var none *ChainErrorPolicy
	require.False(t, none.ReadsJSONAnswersOnly("GET /blocks/1"), "a chain without a policy")
}
