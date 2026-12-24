package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// The REST listener's own replies (MAG-5255; Part I R-C, the REST chapter's sections 1, 2.1 and 4).
// Whenever the router answers a REST request itself, rather than forwarding a node's answer, the
// body is Part I's envelope (ConvertToRestRouterError): the router error's name in error.code and in
// error.data.router_error, one plain sentence, and the request's guid in error.data.guid, the value
// Router-Guid carries. The sentence names no provider, no address and no transport or internal
// error: those stay in the router's log line under the same guid.
//
//	A method the spec has no collection for (PUT, PATCH, DELETE,
//	a method the web framework does not know; HEAD with no GET),
//	on a path some method is served on                              405 + Allow  REQUEST_REFUSED
//	Any method, on a path no method is served on                    400          REQUEST_REFUSED
//	/favicon.ico, in a method other than GET and HEAD [3]           405 + Allow  REQUEST_REFUSED
//	A body or a header block over the size limit                    400          REQUEST_REFUSED
//	An api switched off, a path that cannot be read, a named
//	provider not configured, unusable cross-validation headers,
//	cross-validation only the caller's headers make impossible,
//	a router-providers-block that excludes every provider           400          REQUEST_REFUSED
//	Any method, on a spec with no enabled REST collection [2]       400          REQUEST_REFUSED
//	A write whose outcome is unknown                                500          OUTCOME_UNKNOWN
//	The pinned provider cannot be asked or has already failed       500 [1]      PROVIDER_UNAVAILABLE
//	No provider can serve the request and none was asked,
//	cross-validation the providers cannot staff                     503          NO_PROVIDERS
//	No provider answered: refused, dropped (an unclassified broken
//	connection included), or nothing to forward                    502          NO_PROVIDER_ANSWER
//	No provider answered: timed out                                 504          NO_PROVIDER_ANSWER
//	Cross-validation: the providers disagreed, too few answered     500 [1]      NO_PROVIDER_ANSWER
//	A failed relay that carries a provider's status but no answer   502          NO_PROVIDER_ANSWER
//	Anything else, which the router did not expect                  500          ROUTER_FAULT
//
// [1] The status the relay chose when it chose one, as before; 500 otherwise.
// [2] The router's configuration, not the caller's request (ErrRESTSpecServesNothing): an error
// line, no caller-error count, and never a 405, whose Allow would be empty.
// [3] The favicon route's, which answers GET and HEAD: Allow is GET, HEAD, whatever the spec serves.
//
// Allow lists only the methods the request's path is served with (RFC 9110 §15.5.6): a path no
// method is served on gets the path's 400 in every method, never a 405 naming methods that would be
// refused there too. A request refused for its method or its path is the caller's: a debug line and
// one count, smartrouter_errors_total{error_name="USER_INVALID_REQUEST", source="client"}. The
// path's 400 also writes the relay handler's error-level "http in/out" line, as the 501 it replaces
// did; the 405 writes the debug line only.
// relay_end records the status of each of these replies (RESTFailedRelayStatus).
//
// A HEAD of a path the spec serves with GET is relayed as that GET and answered without the body
// (MAG-3525); Allow lists HEAD wherever it lists GET. A node's answer is forwarded as it came, as
// before. Masked mode (metrics.ReturnMaskedErrors) changes none of these: each sentence is the
// router's own text, with nothing in it to mask.

// restFailedRelay is how the REST listener answers a request that failed: every reply of its own in
// Part I's envelope (restFailedRelayReply). The 405 is answerRESTMethodNotAllowed's, which also sets
// Allow.
var restFailedRelay = failedRelayShape{routerReply: restFailedRelayReply}

// ErrRESTRequestPathUnreadable is a REST request, or a Tendermint RPC GET, whose path the parser
// cannot read (an invalid percent-escape). The listener refuses it with 400 and REQUEST_REFUSED.
var ErrRESTRequestPathUnreadable = errors.New("the request path cannot be read")

// ErrRequestPathAmbiguous is a REST request, or a Tendermint RPC GET, whose decoded path has a segment
// the router does not read as one path (common.AmbiguousRequestPath): a backslash, or a segment that is
// "." or ".." only once its ";" parameters are dropped or once it is decoded one more time. The parser
// wraps it in ErrRESTRequestPathUnreadable, so the listener refuses it as it refuses any path it cannot
// read: 400, REQUEST_REFUSED, before any provider is asked.
var ErrRequestPathAmbiguous = errors.New("the request path has a segment the router does not read as one path")

// requestPathRefusal is the error a parser returns for a decoded request path the router refuses, or
// nil when the path is read as it is.
func requestPathRefusal(path string) error {
	if common.AmbiguousRequestPath(path) {
		return fmt.Errorf("%w: %w", ErrRESTRequestPathUnreadable, ErrRequestPathAmbiguous)
	}
	return nil
}

// ErrRESTSpecServesNothing is a REST request to a router whose spec has no enabled REST collection:
// the chain's spec, or every REST collection in it, is switched off, so no request is relayed and no
// method could go in an Allow. That is the router's configuration, not the caller's request: the
// listener refuses every method as it refuses an api the spec switches off (400, REQUEST_REFUSED),
// the failed request is logged at error level, and it is not counted as a caller's mistake.
var ErrRESTSpecServesNothing = fmt.Errorf("the chain's spec has no enabled REST api collection: %w", common.APIDisabledError)

// RESTMethodNotAllowedError is a REST request in a method the spec has no collection for (decision
// R-D4): the listener refuses it with 405, Allow and REQUEST_REFUSED, and no provider is asked. It
// is common.APINotSupportedError, and carries the methods the request's path is served with, for
// Allow.
type RESTMethodNotAllowedError struct {
	Method string
	Allow  []string
}

func (e *RESTMethodNotAllowedError) Error() string {
	return common.APINotSupportedError.Error() + ": the spec serves no " + e.Method + " request on this path"
}

func (e *RESTMethodNotAllowedError) Unwrap() error {
	return common.APINotSupportedError
}

// restRouterReply is one reply the REST listener writes itself.
type restRouterReply struct {
	status  int
	code    RouterReplyCode
	message string
}

// failedRelayReply is r for the request whose guid is guid: the envelope, with Router-Guid set to the
// guid the body carries.
func (r restRouterReply) failedRelayReply(guid string) failedRelayReply {
	return failedRelayReply{
		status:      r.status,
		body:        ConvertToRestRouterError(r.code, r.message, map[string]string{"guid": guid}),
		contentType: fiber.MIMEApplicationJSONCharsetUTF8,
		guid:        guid,
	}
}

// restFailedRelayReply is the REST listener's reply to a request that failed with err: a refusal of
// the request (restRefusal), a node's answer forwarded as it came, or the router's own reply
// (restRouterReplyFor).
func restFailedRelayReply(relayResult *common.RelayResult, err error, guid string, _ []byte, _ bool, logger *metrics.RPCConsumerLogs) failedRelayReply {
	if _, refused := restRefusal(err); !refused {
		// The router's log line for the failure, under the request's guid: the reply names none of err.
		logger.GetUniqueGuidResponseForError(err, guid)
	}
	return restFailedRelayReplyOf(relayResult, err, guid)
}

// RESTFailedRelayStatus is the HTTP status the REST listener answers a request with that failed with
// err, relayResult being the result it received: the 405 of a method the path is not served with
// (answerRESTMethodNotAllowed), else the status of restFailedRelayReply's reply. relay_end records it,
// so the event's status is the status the client got, the router's own refusals included.
func RESTFailedRelayStatus(relayResult *common.RelayResult, err error) int {
	var notAllowed *RESTMethodNotAllowedError
	if errors.As(err, &notAllowed) {
		return http.StatusMethodNotAllowed
	}
	return restFailedRelayReplyOf(relayResult, err, "").status
}

// restFailedRelayReplyOf is restFailedRelayReply's reply, without the log line.
func restFailedRelayReplyOf(relayResult *common.RelayResult, err error, guid string) failedRelayReply {
	if refusal, ok := restRefusal(err); ok {
		return refusal.failedRelayReply(guid)
	}
	if cf := relayResult.GetClientFacing(); cf != nil && cf.UpstreamStatus != 0 {
		return upstreamFailedRelayReply(cf)
	}
	return restRouterReplyFor(relayResult, err).failedRelayReply(guid)
}

// restRefusal is the router's 400 to a request it refused, before asking any provider, for what the
// request itself says: an api the spec switches off, a path that cannot be read, a
// router-select-provider name none of the router's providers carries, cross-validation headers it
// cannot use, cross-validation only the caller's own headers make impossible (MAG-6223), or a
// router-providers-block that excludes every provider. ok is false for any other error.
func restRefusal(err error) (reply restRouterReply, ok bool) {
	refused := func(message string) (restRouterReply, bool) {
		return restRouterReply{status: http.StatusBadRequest, code: RouterReplyRequestRefused, message: message}, true
	}
	if message, ok := refusedRequestMessage(err); ok {
		return refused(message)
	}
	switch {
	case errors.Is(err, common.APINotSupportedError):
		// A method the spec serves, on a path no collection reaches (RestChainParser.notServedError).
		// A method the spec has no collection for is answerRESTMethodNotAllowed's 405.
		return refused("This path is not served.")
	case errors.Is(err, common.APIDisabledError):
		return refused("This API is disabled on this router.")
	case errors.Is(err, ErrRESTRequestPathUnreadable):
		return refused("The request path cannot be read.")
	case errors.Is(err, ErrInvalidCrossValidationGroups):
		// Read before ErrInvalidCrossValidationHeaders, which it and the next case are as well: the
		// caller's numbers may be right.
		return refused("The router-cross-validation-groups header cannot be used: name at least one provider group, and send it with router-cross-validation-max-participants and router-cross-validation-agreement-threshold.")
	case errors.Is(err, ErrInvalidCrossValidationCompareField):
		return refused("The router-cross-validation-compare-field header cannot be used: name one field of the reply by its path, such as result.hash on JSON-RPC or block_id.hash on REST, and send it with router-cross-validation-max-participants and router-cross-validation-agreement-threshold. A batch and a gRPC request cannot use it.")
	case errors.Is(err, ErrInvalidCrossValidationHeaders):
		return refused("The cross-validation headers cannot be used: send router-cross-validation-max-participants and router-cross-validation-agreement-threshold together, as positive integers, the threshold no greater than the participants.")
	case errors.Is(err, routersession.ProvidersBlockedByCallerError):
		return refused("The request's router-providers-block excludes every provider that could serve this request.")
	}
	return restRouterReply{}, false
}

// restRouterReplyFor is the router's own reply to a request no node's answer settled, by the first of
// these that applies:
//
//   - a write that may have run: OUTCOME_UNKNOWN, never anything that could read as "not sent", with
//     Part I's sentence (common.WriteOutcomeUnknown), as on every interface. The router states every
//     REST write's verdict itself and hands its reply over ready, the outcome headers and the hash on
//     it (rpcsmartrouter's writeOutcomeReply, MAG-5256), so this answers only an unclear write that
//     reaches the listener without one;
//   - no provider answered (the relay's no-answer verdict): NO_PROVIDER_ANSWER, 502 or 504;
//   - cross-validation the providers could not staff: NO_PROVIDERS, 503 (one only the caller's
//     headers make impossible is refused above, MAG-6223); the providers did not agree, or too
//     few answered: NO_PROVIDER_ANSWER at the relay's status;
//   - the pinned provider cannot be asked, or has already failed: PROVIDER_UNAVAILABLE at the relay's
//     status;
//   - no provider can serve the request (none left in the pool, every endpoint disabled, every one
//     too far behind the chain tip) and none was asked: NO_PROVIDERS, 503. After a provider was
//     asked, the same causes fall to the rows below, as on gRPC (grpcRelayFailedReply);
//   - the request's budget ran out before an attempt came back: NO_PROVIDER_ANSWER, 504;
//   - a provider was asked and none gave an answer the router could forward (the reply names one, or
//     the result carries a provider's status), or a provider attempt failed in transport in a way
//     no row classifies (a broken pipe): NO_PROVIDER_ANSWER, 502, or 504 for a timeout;
//   - anything else, a failure no provider was involved in, which the router did not expect:
//     ROUTER_FAULT, 500.
func restRouterReplyFor(relayResult *common.RelayResult, err error) restRouterReply {
	var unknown common.WriteOutcomeUnknown
	if errors.As(err, &unknown) {
		// Part I's sentence for a write whose outcome is unknown; why it is unknown (MAG-4380) is in
		// the router's log line, under the same guid.
		return restRouterReply{status: http.StatusInternalServerError, code: RouterReplyOutcomeUnknown, message: unknown.WriteOutcomeUnknownMessage()}
	}
	if cf := relayResult.GetClientFacing(); cf != nil {
		if cf.TimedOut {
			return restRouterReply{status: http.StatusGatewayTimeout, code: RouterReplyNoProviderAnswer, message: restTimedOutMessage(cf.Timeout)}
		}
		return restRouterReply{status: http.StatusBadGateway, code: RouterReplyNoProviderAnswer, message: restNoAnswerMessage}
	}
	if relayResult != nil {
		switch relayResult.CrossValidationFailureReason {
		case common.CrossValidationReasonInsufficientCapacity, common.CrossValidationReasonInsufficientGroups:
			return restRouterReply{status: http.StatusServiceUnavailable, code: RouterReplyNoProviders, message: "Not enough providers can serve this request to cross-validate it."}
		case common.CrossValidationReasonNoAgreement, common.CrossValidationReasonDiversityUnmet, common.CrossValidationReasonGroupQuorumUnmet:
			return restRouterReply{status: failedRelayStatus(relayResult), code: RouterReplyNoProviderAnswer, message: "The providers did not agree on an answer."}
		case common.CrossValidationReasonCompareFieldMissing:
			return restRouterReply{status: failedRelayStatus(relayResult), code: RouterReplyNoProviderAnswer, message: "No provider's reply carries the field named in router-cross-validation-compare-field."}
		case common.CrossValidationReasonInsufficientResponses:
			return restRouterReply{status: failedRelayStatus(relayResult), code: RouterReplyNoProviderAnswer, message: "Too few providers answered to cross-validate this request."}
		}
	}
	// The pin, and a pool with nothing to ask, are named as gRPC names them (notServedNamedCode): an
	// empty pool is NO_PROVIDERS only when no provider was asked. Once one was, the request ran out
	// of providers after an attempt, and the rows below read it as NO_PROVIDER_ANSWER.
	nothingSent := !providerWasAsked(relayResult) && !carriesProviderStatus(relayResult)
	if routerError, named := notServedNamedCode(err, nothingSent); named {
		if routerError == RouterReplyProviderUnavailable {
			return restRouterReply{status: failedRelayStatus(relayResult), code: routerError, message: "The selected provider cannot be asked."}
		}
		return restRouterReply{status: http.StatusServiceUnavailable, code: routerError, message: "No provider can serve this request."}
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		// The budget ran out, waiting to select a provider included: the relay ends with its
		// context's own error, and GetSessions' selection-lock error never reaches a listener.
		return restRouterReply{status: http.StatusGatewayTimeout, code: RouterReplyNoProviderAnswer, message: restTimedOutMessage(0)}
	case providerWasAsked(relayResult), carriesProviderStatus(relayResult):
		return restRouterReply{status: http.StatusBadGateway, code: RouterReplyNoProviderAnswer, message: restNoAnswerMessage}
	}
	if transport, timedOut := providerTransportFailure(err); transport {
		if timedOut {
			return restRouterReply{status: http.StatusGatewayTimeout, code: RouterReplyNoProviderAnswer, message: restTimedOutMessage(0)}
		}
		return restRouterReply{status: http.StatusBadGateway, code: RouterReplyNoProviderAnswer, message: restNoAnswerMessage}
	}
	return restRouterReply{status: http.StatusInternalServerError, code: RouterReplyRouterFault, message: "The router could not complete this request."}
}

// restNoAnswerMessage is the sentence of the router's 502.
const restNoAnswerMessage = "No provider answered this request."

// restTimedOutMessage is the sentence of the router's 504: it names the request's timeout when the
// router knows it.
func restTimedOutMessage(timeout time.Duration) string {
	if timeout > 0 {
		return "No provider answered this request within " + timeout.String() + "."
	}
	return "No provider answered this request within its timeout."
}

// providerTransportFailure reports whether err is a network failure of an attempt on a provider,
// one no row classifies (a write on a connection the node closed, a reset): the relay talks to the
// network only to reach providers, so the provider did not answer, and the router did not fail. The
// sentence names no failure kind either way (ticket 5255: no transport text). timedOut is true for a
// network timeout.
func providerTransportFailure(err error) (transport, timedOut bool) {
	var urlErr *url.Error
	var opErr *net.OpError
	if !errors.As(err, &urlErr) && !errors.As(err, &opErr) && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
		return false, false
	}
	var netErr net.Error
	return true, errors.As(err, &netErr) && netErr.Timeout()
}

// carriesProviderStatus reports whether a failed relay's result carries a status the router does not
// give a failure of its own. The router puts 500 on a failure it builds (RelayProcessor's
// buildFailureResult, an unclear write); any other status is a provider's reply the relay handed on,
// or the relay's verdict that every provider refused for rate. Either way a provider was asked, so
// the failure is not the router's (ticket 5255: ROUTER_FAULT is 500, and 503 is NO_PROVIDERS).
func carriesProviderStatus(relayResult *common.RelayResult) bool {
	status := relayResult.GetStatusCode()
	return status != 0 && status != http.StatusInternalServerError
}

// providerWasAsked reports whether a failed relay asked a provider: its reply names one in
// Router-Provider-Address, as every reply does once an attempt went out.
func providerWasAsked(relayResult *common.RelayResult) bool {
	for _, header := range relayResult.GetReply().GetMetadata() {
		if strings.EqualFold(header.Name, common.PROVIDER_ADDRESS_HEADER_NAME) && header.Value != "" {
			return true
		}
	}
	return false
}

// answerRESTMethodNotAllowed answers a request in a method the spec has no collection for (decision
// R-D4), or a HEAD whose GET is a write: 405, Allow with the methods the path is served with,
// Router-Guid, and REQUEST_REFUSED. No provider is asked. handled is false for any other error, a
// path no collection reaches included (restRefusal's 400).
func answerRESTMethodNotAllowed(ctx context.Context, fiberCtx *fiber.Ctx, err error, chainID string) (handled bool, sendErr error) {
	var notAllowed *RESTMethodNotAllowedError
	if !errors.As(err, &notAllowed) {
		return false, nil
	}
	allow := notAllowed.Allow
	guidValue, _ := utils.GetUniqueIdentifier(ctx)
	guid := strconv.FormatUint(guidValue, 10)
	logRESTRequestRefused(chainID, guid, fiberCtx.Method(), fiberCtx.Path(), restRefusedForItsMethod)
	return true, sendRESTMethodNotAllowed(fiberCtx, guid, allow)
}

// sendRESTMethodNotAllowed writes the 405 of a request in a method the path is not served with:
// Allow, Router-Guid, REQUEST_REFUSED.
func sendRESTMethodNotAllowed(fiberCtx *fiber.Ctx, guid string, allow []string) error {
	fiberCtx.Set(fiber.HeaderAllow, strings.Join(allow, ", "))
	return sendRESTRouterReply(fiberCtx, guid, restRouterReply{
		status: fiber.StatusMethodNotAllowed, code: RouterReplyRequestRefused, message: "This path is not served with HTTP " + fiberCtx.Method() + ".",
	})
}

// countRESTPathNotServed records a request the relay refused for its path, a path no collection of
// its method reaches (pathNotServedError), which restFailedRelayReply answers with 400: the
// caller's request (logRESTRequestRefused). It records nothing for any other error.
func countRESTPathNotServed(ctx context.Context, err error, chainID, method, path string) {
	var notAllowed *RESTMethodNotAllowedError
	if !errors.Is(err, common.APINotSupportedError) || errors.As(err, &notAllowed) {
		return
	}
	guidValue, _ := utils.GetUniqueIdentifier(ctx)
	logRESTRequestRefused(chainID, strconv.FormatUint(guidValue, 10), method, path, restRefusedForItsPath)
}

// Why logRESTRequestRefused's line says the request was refused.
const (
	restRefusedForItsMethod = "REST request refused: the path is not served with this method"
	restRefusedForItsPath   = "REST request refused: no method is served on this path"
)

// logRESTRequestRefused records a request refused for its method or its path: the caller's request,
// so a debug line and one caller-error count, never a node's error. Before MAG-5255 the listener
// counted such a request as NODE_ENDPOINT_NOT_FOUND and answered it with 501.
func logRESTRequestRefused(chainID, guid, method, path, why string) {
	common.EmitErrorMetric(common.RouterErrorUserInvalidRequest, chainID, common.ErrorOrigin{APIInterface: spectypes.APIInterfaceRest, Source: common.ErrorSourceClient})
	utils.FormatDebug(why,
		utils.LogAttr("GUID", guid),
		utils.LogAttr("method", method),
		utils.LogAttr("path", path),
		utils.LogAttr("error_name", common.RouterErrorUserInvalidRequest.Name),
	)
}

// faviconPath is the favicon route's path (createAndSetupBaseAppListener).
const faviconPath = "/favicon.ico"

// faviconMethods is the Allow of the favicon route, which answers GET and HEAD itself.
var faviconMethods = []string{http.MethodGet, http.MethodHead}

// refuseOtherFaviconMethods answers /favicon.ico in a method other than GET and HEAD, which the
// favicon route leaves to the listener (listenerAppOption.faviconGetOnly): 405, with the favicon
// route's methods in Allow, never the methods the spec would serve the path with. No provider is
// asked. Any other request goes on to the routes after it.
func refuseOtherFaviconMethods(chainID string) fiber.Handler {
	return func(fiberCtx *fiber.Ctx) error {
		method := fiberCtx.Method()
		if fiberCtx.Path() != faviconPath || method == fiber.MethodGet || method == fiber.MethodHead || method == fiber.MethodOptions {
			return fiberCtx.Next()
		}
		guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
		logRESTRequestRefused(chainID, guid, method, faviconPath, restRefusedForItsMethod)
		return sendRESTMethodNotAllowed(fiberCtx, guid, faviconMethods)
	}
}

// restRouterReplyForSpecServingNothing is the router's reply to any request on a REST listener whose
// spec has no enabled REST collection (ErrRESTSpecServesNothing): restRefusal's disabled-api 400.
var restRouterReplyForSpecServingNothing, _ = restRefusal(ErrRESTSpecServesNothing)

// logRESTSpecServesNothing records a request in a method the web framework does not know, on a REST
// listener whose spec serves nothing: the router's configuration, so an error line, and not the
// caller-error count. A request in a known method is logged by the relay handler's failure line.
func logRESTSpecServesNothing(chainID, guid, method, path string) {
	utils.FormatError("REST request refused: the chain's spec serves no REST request", ErrRESTSpecServesNothing,
		utils.LogAttr("GUID", guid),
		utils.LogAttr("chain_id", chainID),
		utils.LogAttr("method", method),
		utils.LogAttr("path", path),
	)
}

// sendRESTRouterReply writes reply on fiberCtx with Router-Guid guid.
func sendRESTRouterReply(fiberCtx *fiber.Ctx, guid string, reply restRouterReply) error {
	fiberCtx.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
	fiberCtx.Set(common.GUID_HEADER_NAME, guid)
	fiberCtx.Status(reply.status)
	return fiberCtx.Send(ConvertToRestRouterError(reply.code, reply.message, map[string]string{"guid": guid}))
}

// restFrameworkErrorHandler answers what the web framework refuses before any REST route runs, and an
// error a route returns, as the router's own reply: the envelope, Router-Guid, and the CORS headers
// the listener's other replies carry, since the CORS middleware has not run.
//
//   - A body over the size limit, or a header block over the read buffer: 400 and REQUEST_REFUSED.
//     The framework answered 413 and 431 with plain text; the ticket refuses a request the router
//     will not read with 400, as it does every refusal but a method the path is not served with.
//   - A body in a content coding the router does not decode, or one that does not decode
//     (decodeRequestBody): 415 or 400 and REQUEST_REFUSED, with the refusal's own sentence.
//   - Any other 4xx the framework gives (a request it cannot read, a read that timed out): its
//     status, REQUEST_REFUSED.
//   - Anything else: ROUTER_FAULT, 500, a 5xx of the framework's included (its 502 for a network
//     error reading the request): ROUTER_FAULT is always 500, and 502 is NO_PROVIDER_ANSWER's.
func restFrameworkErrorHandler(cmdFlags common.ConsumerCmdFlags, chainID string) fiber.ErrorHandler {
	return func(fiberCtx *fiber.Ctx, err error) error {
		guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
		reply := restFrameworkErrorReply(fiberCtx, err)
		utils.FormatInfo("REST request answered by the router: the web framework refused it or a route failed",
			utils.LogAttr("GUID", guid),
			utils.LogAttr("chain_id", chainID),
			utils.LogAttr("method", fiberCtx.Method()),
			utils.LogAttr("path", fiberCtx.Path()),
			utils.LogAttr("status", reply.status),
			utils.LogAttr("router_error", reply.code.Name),
			utils.LogAttr("error", err),
		)
		setCORSResponseHeaders(fiberCtx, cmdFlags)
		return sendRESTRouterReply(fiberCtx, guid, reply)
	}
}

// restFrameworkErrorReply is restFrameworkErrorHandler's reply to err.
func restFrameworkErrorReply(fiberCtx *fiber.Ctx, err error) restRouterReply {
	refused := func(status int, message string) restRouterReply {
		return restRouterReply{status: status, code: RouterReplyRequestRefused, message: message}
	}
	if refusal, ok := requestBodyRefusal(err); ok {
		return refused(refusal.Code, refusal.Message)
	}
	switch {
	case errors.Is(err, fiber.ErrRequestEntityTooLarge):
		return refused(http.StatusBadRequest, "The request body is larger than the "+strconv.Itoa(fiberCtx.App().Config().BodyLimit)+" bytes the router accepts.")
	case errors.Is(err, fiber.ErrRequestHeaderFieldsTooLarge):
		return refused(http.StatusBadRequest, "The request headers are larger than the router accepts.")
	}
	var fiberErr *fiber.Error
	if errors.As(err, &fiberErr) && fiberErr.Code >= 400 && fiberErr.Code < 500 {
		return refused(fiberErr.Code, "The router could not read this request.")
	}
	return restRouterReply{status: http.StatusInternalServerError, code: RouterReplyRouterFault, message: "The router could not complete this request."}
}

// refuseUnknownMethods puts the router's own reply on a request in a method the web framework does not
// know (PROPFIND, a misspelled verb), which the framework answers with a plain-text 400 before any
// middleware or route runs: the refusal the parser gives the method on the path (methodRefusal), a
// 405 with Allow, the path's 400, or the 400 of a spec that serves nothing; without the parser, 400.
// Each carries Router-Guid and the CORS headers, and no provider is asked.
func refuseUnknownMethods(app *fiber.App, cmdFlags common.ConsumerCmdFlags, chainID string, methodRefusal func(method, path string) error) {
	known := make(map[string]struct{}, len(app.Config().RequestMethods))
	for _, method := range app.Config().RequestMethods {
		known[method] = struct{}{}
	}
	server := app.Server()
	frameworkHandler := server.Handler
	server.Handler = func(requestCtx *fasthttp.RequestCtx) {
		if _, ok := known[string(requestCtx.Method())]; ok {
			frameworkHandler(requestCtx)
			return
		}
		fiberCtx := app.AcquireCtx(requestCtx)
		defer app.ReleaseCtx(fiberCtx)
		guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
		method := string(requestCtx.Method())
		path := "/" + strings.TrimLeft(string(requestCtx.Path()), "/")
		setCORSResponseHeaders(fiberCtx, cmdFlags)
		if methodRefusal == nil {
			logRESTRequestRefused(chainID, guid, method, path, restRefusedForItsMethod)
			_ = sendRESTRouterReply(fiberCtx, guid, restRouterReply{status: http.StatusBadRequest, code: RouterReplyRequestRefused, message: "The router does not serve HTTP " + method + "."})
			return
		}
		err := methodRefusal(method, path)
		var notAllowed *RESTMethodNotAllowedError
		switch {
		case errors.Is(err, ErrRESTSpecServesNothing):
			// The router's configuration, refused as every method is there.
			logRESTSpecServesNothing(chainID, guid, method, path)
			_ = sendRESTRouterReply(fiberCtx, guid, restRouterReplyForSpecServingNothing)
		case errors.As(err, &notAllowed):
			logRESTRequestRefused(chainID, guid, method, path, restRefusedForItsMethod)
			_ = sendRESTMethodNotAllowed(fiberCtx, guid, notAllowed.Allow)
		default:
			// A path no method is served on: the path's 400, as in every other method.
			refusal, _ := restRefusal(err)
			logRESTRequestRefused(chainID, guid, method, path, restRefusedForItsPath)
			_ = sendRESTRouterReply(fiberCtx, guid, refusal)
		}
	}
}
