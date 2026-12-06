package chainlib

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// FailureReason names a failure by what the code knows of it, never by its text, and applies its
// rules in order: what decided nothing about the node (no definition, a rate limit, the deadline)
// before the check it was charged to, and the check before how the request failed.
func TestFailureReason(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	mismatch := failedFor(ReasonMismatch, errors.New("expected and received are different"))

	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"no error", nil, ""},
		{"no method definition, under a check", &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("head: %w", routersession.ErrNoMethodDescriptor)}, ReasonNoMethodDefinition},
		{"a rate limit, under connect", &VerificationFailure{Check: CheckConnect, Err: fmt.Errorf("dial: %w", common.StatusCodeError429)}, ReasonRateLimited},
		{"a url held off after a rate limit", ErrNotAskedHeldOff, ReasonRateLimited},
		{"a rate limit the deadline came with", deadlineContext(expired, fmt.Errorf("send: %w", common.StatusCodeError429)), ReasonRateLimited},
		{"a check the deadline never started", errCheckNotRun, ReasonDeadline},
		{"a dial the deadline cut off", &VerificationFailure{Check: CheckConnect, Err: deadlineContext(expired, errors.New("dial tcp: i/o timeout"))}, ReasonDeadline},
		{"a check the deadline cut off", deadlineContext(expired, mismatch), ReasonDeadline},
		{"a dial", &VerificationFailure{Check: CheckConnect, Err: errors.New("connection refused")}, ReasonUnreachable},
		{"config", &VerificationFailure{Check: CheckConfig, Err: errors.New("no http url")}, ReasonConfig},
		{"an add-on the spec does not define", &VerificationFailure{Check: CheckUnsupportedAddon, Err: errors.New("unknown")}, ReasonUnsupportedAddon},
		{"no head", &VerificationFailure{Check: CheckLatestBlock, Err: errors.New("latest block unavailable")}, ReasonNoLatestBlock},
		{"a mismatch, charged to its check", &VerificationFailure{Check: "chain-id", Err: fmt.Errorf("chain-id verification failed: %w", mismatch)}, ReasonMismatch},
		{"a request that got no reply", failedFor(ReasonRequestFailed, errors.New("send failed")), ReasonRequestFailed},
		{"a node error", failedFor(ReasonNodeError, errors.New("node error")), ReasonNodeError},
		{"a reply that does not parse", failedFor(ReasonBadReply, errors.New("parse")), ReasonBadReply},
		{"a check the spec cannot build", failedFor(ReasonSpec, errors.New("misconfiguration")), ReasonSpec},
		{"anything else", errors.New("something"), ReasonOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, FailureReason(tc.err))
		})
	}
}

// A check's request that the node refused with HTTP 401 or 403 is unauthorized, read from the
// error's type wherever the transport put the status; any other failed request is request_failed.
func TestRequestFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"a JSON-RPC 401, classed by the router", fmt.Errorf("send: %w", common.NewRouterError(common.RouterErrorNodeUnauthorized, "401 Unauthorized")), ReasonUnauthorized},
		{"a JSON-RPC 403, as the client's error", fmt.Errorf("send: %w", rpcclient.HTTPError{StatusCode: 403, Status: "403 Forbidden"}), ReasonUnauthorized},
		{"a 401 from a direct sender", fmt.Errorf("send: %w", routersession.NewHTTPStatusError(401, "401 Unauthorized", nil, nil)), ReasonUnauthorized},
		{"a 403 from a direct sender", fmt.Errorf("send: %w", routersession.NewHTTPStatusError(403, "403 Forbidden", nil, nil)), ReasonUnauthorized},
		{"a 402, as the client's error", rpcclient.HTTPError{StatusCode: 402, Status: "402 Payment Required"}, ReasonRequestFailed},
		{"a 500 from a direct sender", routersession.NewHTTPStatusError(500, "500 Internal Server Error", nil, nil), ReasonRequestFailed},
		{"a transport error", errors.New("connection reset by peer"), ReasonRequestFailed},
		{"a text that names a 401", errors.New("401 Unauthorized"), ReasonRequestFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, requestFailure(tc.err))
		})
	}
}

// Classing a failure leaves its text as it was: health rows and log lines read it.
func TestFailureReason_KeepsTheText(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	cause := errors.New("dial tcp: i/o timeout")
	require.Equal(t, "verification deadline exceeded: dial tcp: i/o timeout", deadlineContext(expired, cause).Error())
	require.ErrorIs(t, deadlineContext(expired, cause), cause)
	require.Equal(t, "parse", failedFor(ReasonBadReply, errors.New("parse")).Error())
	require.NoError(t, failedFor(ReasonBadReply, nil))
}

// CheckVerdicts lists each check of a pass once, over every url that ran it: failed when any url
// failed it, with the first failing url's reason and every failing url's position. A url that could
// not be dialed and an add-on the spec does not define are checks of their own.
func TestCheckVerdicts(t *testing.T) {
	a := common.NodeUrl{Url: "https://a", Addons: []string{"debug", "nonsense"}}
	b := common.NodeUrl{Url: "https://b", Addons: []string{"debug"}}
	c := common.NodeUrl{Url: "https://c"}
	admission, err := admissionFrom([]nodeUrlOutcome{
		{url: a, served: a, unknown: []string{"nonsense"}, checks: []checkOutcome{
			{verification: baseCollectionOnly("chain-id")},
			{verification: addonScoped("enabled", "debug"), err: failedFor(ReasonNodeError, errors.New("method not found"))},
		}},
		{url: b, served: b, checks: []checkOutcome{
			{verification: baseCollectionOnly("chain-id")},
			{verification: addonScoped("enabled", "debug"), err: failedFor(ReasonMismatch, errors.New("expected and received are different"))},
		}},
		{url: c, served: c, err: &VerificationFailure{Check: CheckConnect, Err: errors.New("connection refused")}},
	})
	require.NoError(t, err)
	require.Equal(t, []CheckVerdict{
		{CheckID: CheckID{Name: CheckUnsupportedAddon, Addon: "nonsense"}, Reason: ReasonUnsupportedAddon, Severity: "PartialFail", FailedURLs: []int{0}},
		{CheckID: CheckID{Name: "chain-id"}, Passed: true},
		{CheckID: CheckID{Name: "enabled", Addon: "debug"}, Reason: ReasonNodeError, Severity: "PartialFail", FailedURLs: []int{0, 1}},
		{CheckID: CheckID{Name: CheckConnect}, Reason: ReasonUnreachable, Severity: "Fail", FailedURLs: []int{2}},
	}, admission.CheckVerdicts())
	require.Empty(t, ProviderAdmission{}.CheckVerdicts(), "an admission no pass produced has no checks")
}
