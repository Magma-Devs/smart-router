package chainlib

import (
	"errors"
	"net/http"
	"slices"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The reason a check failed, as a name from a fixed list rather than the error's text.
// FailureReason applies them in this order.
const (
	// A check no provider of the chain has given a method definition for could not run (MAG-5134).
	ReasonNoMethodDefinition = "no_method_definition"
	// The node, or the router's hold-off after one, refused the request as over its rate limit.
	ReasonRateLimited = "rate_limited"
	// The provider's verification deadline passed before the check, the dial or the head read
	// finished, or before the check started.
	ReasonDeadline = "deadline"
	// The node url could not be dialed.
	ReasonUnreachable = "unreachable"
	// The provider's configured urls cannot work as given (CheckConfig).
	ReasonConfig = "config"
	// The url names an add-on or extension the spec does not define (CheckUnsupportedAddon).
	ReasonUnsupportedAddon = "unsupported_addon"
	// The check needs the node's latest block, and the head read failed (CheckLatestBlock).
	ReasonNoLatestBlock = "no_latest_block"
	// The node refused the check's request with HTTP 401 or 403: the router's credentials or its
	// access (requestFailure).
	ReasonUnauthorized = "unauthorized"
	// The check's request failed: a transport error, another HTTP error status, or no reply.
	ReasonRequestFailed = "request_failed"
	// The node answered the check's request with an error the interface's checker recognises: a
	// JSON-RPC error object, a gRPC error status.
	ReasonNodeError = "node_error"
	// The node's reply could not be parsed for the value the check reads, and is no error reply.
	ReasonBadReply = "bad_reply"
	// The node answered, and its value is not the one the spec expects: another chain's id, a
	// block the node has pruned, a head too low.
	ReasonMismatch = "mismatch"
	// The check could not be built from the spec's verification.
	ReasonSpec = "spec"
	// None of the above.
	ReasonOther = "other"
)

// checkFailure is a check's error with the reason it failed. Its text is the error's own.
type checkFailure struct {
	reason string
	err    error
}

func (e *checkFailure) Error() string { return e.err.Error() }
func (e *checkFailure) Unwrap() error { return e.err }

// failedFor is err classed under reason; a nil err stays nil.
func failedFor(reason string, err error) error {
	if err == nil {
		return nil
	}
	return &checkFailure{reason: reason, err: err}
}

// requestFailure is the reason a check's request failed: unauthorized for an HTTP 401 or 403,
// read from the error's type, request_failed otherwise. A JSON-RPC 401 arrives classed as
// NODE_UNAUTHORIZED and a 403 as NODE_ACCESS_DENIED (the provider refusing the router, MAG-5248
// item 1), or as the client's HTTPError.
func requestFailure(err error) string {
	var clientStatus rpcclient.HTTPError
	var directStatus *routersession.HTTPStatusError
	status := 0
	switch {
	case errors.Is(err, common.RouterErrorNodeUnauthorized), errors.Is(err, common.RouterErrorNodeAccessDenied):
		return ReasonUnauthorized
	case errors.As(err, &clientStatus):
		status = clientStatus.StatusCode
	case errors.As(err, &directStatus) && directStatus != nil:
		status = directStatus.StatusCode
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return ReasonUnauthorized
	}
	return ReasonRequestFailed
}

// nodeAnswer is a check's or head read's error that came with the node's own error reply, and the
// error registry's reading of that reply (MAG-5861). Its text is the error's own.
type nodeAnswer struct {
	verdict *common.RouterError
	err     error
}

func (e *nodeAnswer) Error() string { return e.err.Error() }
func (e *nodeAnswer) Unwrap() error { return e.err }

// answeredWith is err carrying the registry's reading of the node's error reply; err as it is
// when either is nil.
func answeredWith(verdict *common.RouterError, err error) error {
	if verdict == nil || err == nil {
		return err
	}
	return &nodeAnswer{verdict: verdict, err: err}
}

// nodeSaysMethodUnknown reports whether err came with a reply in which the node says it does not
// know the method it was asked: the error registry's method-unknown rows, NODE_METHOD_NOT_FOUND
// (JSON-RPC -32601 and the wordings filed with it) and NODE_UNIMPLEMENTED (gRPC Unimplemented, HTTP
// 501). A node that knows the method but refuses it (NODE_METHOD_NOT_SUPPORTED) does not.
func nodeSaysMethodUnknown(err error) bool {
	var answer *nodeAnswer
	if !errors.As(err, &answer) {
		return false
	}
	return answer.verdict.Code == common.RouterErrorNodeMethodNotFound.Code || answer.verdict.Code == common.RouterErrorNodeUnimplemented.Code
}

// replyVerdict is the error registry's reading of a reply the node answered with an error, or nil
// for a reply that is none: a gRPC error by its status, a JSON-RPC error object by its code and
// message, any other error reply by its status and the interface checker's message.
func (cf *ChainFetcher) replyVerdict(chainMessage ChainMessageForSend, reply *RelayReplyWrapper) *common.RouterError {
	if reply == nil || reply.RelayReply == nil {
		return nil
	}
	scope := common.ChainScopeOf(cf.endpoint.ChainID)
	if nodeErr := grpcNodeErrorReply(reply, chainMessage); nodeErr != nil {
		return common.ClassifyErrorIn(nil, scope, common.TransportGRPC, reply.StatusCode, nodeErr.Error())
	}
	hasError, message := chainMessage.CheckResponseError(reply.RelayReply.Data, reply.StatusCode)
	code := reply.StatusCode
	if input, err := FormatResponseForParsing(reply.RelayReply, chainMessage); err == nil {
		if jsonErr := input.GetError(); jsonErr != nil {
			hasError, code, message = true, jsonErr.Code, jsonErr.Message
		}
	}
	if !hasError {
		return nil
	}
	return common.ClassifyErrorIn(nil, scope, common.ApiInterfaceToTransport(cf.endpoint.ApiInterface), code, message)
}

// sendVerdict is the error registry's reading of a request the node url failed: the error reply
// an HTTP error status carried, a gRPC status, or the status alone.
func (cf *ChainFetcher) sendVerdict(err error) *common.RouterError {
	verdict, _, _ := ClassifyNodeErrorWithDetailsIn(err, common.ChainScopeOf(cf.endpoint.ChainID), common.ApiInterfaceToTransport(cf.endpoint.ApiInterface))
	return verdict
}

// deadlineFailure is a failure that came with the pass's deadline (deadlineContext).
type deadlineFailure struct{ err error }

func (e *deadlineFailure) Error() string { return "verification deadline exceeded: " + e.err.Error() }
func (e *deadlineFailure) Unwrap() error { return e.err }

// FailureReason names why a verification error failed, from the list above, or "" for no error.
func FailureReason(err error) string {
	var deadline *deadlineFailure
	var classed *checkFailure
	switch {
	case err == nil:
		return ""
	case noMethodDefinition(err):
		return ReasonNoMethodDefinition
	case IsRateLimitFailure(err):
		return ReasonRateLimited
	case FailedCheck(err) == CheckNotRun, errors.As(err, &deadline):
		return ReasonDeadline
	}
	switch FailedCheck(err) {
	case CheckConnect:
		return ReasonUnreachable
	case CheckConfig:
		return ReasonConfig
	case CheckUnsupportedAddon:
		return ReasonUnsupportedAddon
	case CheckLatestBlock:
		return ReasonNoLatestBlock
	}
	if errors.As(err, &classed) {
		return classed.reason
	}
	return ReasonOther
}

// CheckVerdict is one check of a provider's pass, over every node url that ran it. A failure of
// the url itself (it could not be dialed, it names an add-on the spec does not define) is a
// check under that failure's own name: connect, unsupported-addon.
type CheckVerdict struct {
	CheckID
	// Passed: no url failed it.
	Passed bool
	// Reason is FailureReason of the first failing url's error, in the order the pass verified them.
	Reason string
	// Severity is the spec's severity of the check as it failed (EffectiveSeverity), "Fail" for a
	// url that could not be dialed or listed, "PartialFail" for an add-on the spec does not define.
	Severity string
	// FailedURLs are the positions, in the list the pass verified, of the urls that failed it.
	FailedURLs []int
}

// CheckVerdicts lists every check of the pass, once each, in the order the pass first met them.
// An admission no pass produced has none.
func (a ProviderAdmission) CheckVerdicts() []CheckVerdict {
	var verdicts []CheckVerdict
	at := map[CheckID]int{}
	record := func(id CheckID, index int, reason, severity string) {
		position, seen := at[id]
		if !seen {
			position = len(verdicts)
			at[id] = position
			verdicts = append(verdicts, CheckVerdict{CheckID: id, Passed: true})
		}
		if reason == "" {
			return
		}
		verdict := &verdicts[position]
		if verdict.Passed {
			verdict.Passed, verdict.Reason, verdict.Severity = false, reason, severity
		}
		if !slices.Contains(verdict.FailedURLs, index) {
			verdict.FailedURLs = append(verdict.FailedURLs, index)
		}
	}
	for index, outcome := range a.pass {
		if outcome.err != nil {
			name := FailedCheck(outcome.err)
			if name == "" {
				name = CheckConnect
			}
			record(CheckID{Name: name}, index, FailureReason(outcome.err), spectypes.ParseValue_Fail.String())
		}
		for _, name := range outcome.unknown {
			record(CheckID{Name: CheckUnsupportedAddon, Addon: name}, index, ReasonUnsupportedAddon, spectypes.ParseValue_PartialFail.String())
		}
		for _, check := range outcome.checks {
			record(checkIDOf(check.verification), index, FailureReason(check.err), EffectiveSeverity(check.verification).String())
		}
	}
	return verdicts
}
