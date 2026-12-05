package chainlib

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// The REST listener's own replies (MAG-5255; Part I R-C, the REST chapter's sections 1, 2.1 and 4).
// Whenever the router answers a REST request itself, rather than forwarding a node's answer, the
// body is Part I's envelope (ConvertToRestRouterError): the router error's name in error.code and in
// error.data.router_error, one plain sentence, and the request's guid in error.data.guid, the value
// Router-Guid carries. The sentence names no provider, no address and no transport or internal
// error: those stay in the router's log line under the same guid.
//
//	A method the spec has no collection for (HEAD and DELETE too)  405 + Allow  REQUEST_REFUSED
//	A body over the size limit                                     400          REQUEST_REFUSED
//	An api switched off, a named provider not configured,
//	a path that cannot be read                                     400          REQUEST_REFUSED
//	A write whose outcome is unknown                               500          OUTCOME_UNKNOWN
//	The pinned provider cannot be asked                            500 [1]      PROVIDER_UNAVAILABLE
//	No provider can serve the request                              503          NO_PROVIDERS
//	No provider answered: refused or dropped                       502          NO_PROVIDER_ANSWER
//	No provider answered: timed out                                504          NO_PROVIDER_ANSWER
//	Anything else the router could not complete                    500 [1]      ROUTER_FAULT
//
// [1] The status the relay chose when it chose one, as before; 500 otherwise.
//
// A node's answer is forwarded as it came, as before. Masked mode (metrics.ReturnMaskedErrors) changes
// none of these: each sentence is the router's own text, with nothing in it to mask.

// restFailedRelay is how the REST listener answers a request that failed: every reply of its own in
// Part I's envelope (restFailedRelayReply). The 405 is answerRESTMethodNotAllowed's, which also sets
// Allow.
var restFailedRelay = failedRelayShape{routerReply: restFailedRelayReply}

// ErrRESTRequestPathUnreadable is a REST request whose path the parser cannot read (an invalid
// percent-escape). The listener refuses it with 400 and REQUEST_REFUSED.
var ErrRESTRequestPathUnreadable = errors.New("the request path cannot be read")

// RESTMethodNotAllowedError is a REST request in a method the spec has no collection for (decision
// R-D4): the listener refuses it with 405, Allow and REQUEST_REFUSED, and no provider is asked. It
// is common.APINotSupportedError, and carries the methods the request's path is served with, for
// Allow.
type RESTMethodNotAllowedError struct {
	Method string
	Allow  []string
}

func (e *RESTMethodNotAllowedError) Error() string {
	return common.APINotSupportedError.Error() + ": the spec has no " + e.Method + " collection"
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
func restFailedRelayReply(relayResult *common.RelayResult, err error, guid string, logger *metrics.RPCConsumerLogs) failedRelayReply {
	if refusal, ok := restRefusal(err); ok {
		return refusal.failedRelayReply(guid)
	}
	// The router's log line for the failure, under the request's guid: the reply names none of err.
	logger.GetUniqueGuidResponseForError(err, guid)
	if cf := relayResult.GetClientFacing(); cf != nil && cf.UpstreamStatus != 0 {
		return failedRelayReply{
			status:       cf.UpstreamStatus,
			body:         cf.UpstreamBody,
			contentType:  cf.UpstreamContentType,
			fromUpstream: true,
		}
	}
	return restRouterReplyFor(relayResult, err).failedRelayReply(guid)
}

// restRefusal is the router's 400 to a request it refused before asking any provider: an api the
// spec switches off, a router-select-provider name none of the router's providers carries, or a path
// that cannot be read. ok is false for any other error.
func restRefusal(err error) (reply restRouterReply, ok bool) {
	refused := func(message string) (restRouterReply, bool) {
		return restRouterReply{status: http.StatusBadRequest, code: RouterReplyRequestRefused, message: message}, true
	}
	if message, ok := refusedRequestMessage(err); ok {
		return refused(message)
	}
	switch {
	case errors.Is(err, common.APIDisabledError):
		return refused("This API is disabled on this router.")
	case errors.Is(err, ErrRESTRequestPathUnreadable):
		return refused("The request path cannot be read.")
	}
	return restRouterReply{}, false
}

// restRouterReplyFor is the router's own reply to a request no node's answer settled. A write that
// may have run is read first: it is never answered as anything that could read as "not sent". Its
// sentence is the router's own for the write, as before; the write's outcome headers and Part I's
// sentence are the write chapter's (ticket 5256).
func restRouterReplyFor(relayResult *common.RelayResult, err error) restRouterReply {
	var unknown common.WriteOutcomeUnknown
	if errors.As(err, &unknown) {
		// The router's sentence for the write, which says why its outcome is unknown (MAG-4380).
		return restRouterReply{status: http.StatusInternalServerError, code: RouterReplyOutcomeUnknown, message: unknown.WriteOutcomeUnknownMessage()}
	}
	if cf := relayResult.GetClientFacing(); cf != nil {
		if cf.TimedOut {
			return restRouterReply{status: http.StatusGatewayTimeout, code: RouterReplyNoProviderAnswer, message: restTimedOutMessage(cf)}
		}
		return restRouterReply{status: http.StatusBadGateway, code: RouterReplyNoProviderAnswer, message: "No provider answered this request."}
	}
	switch {
	case errors.Is(err, routersession.SelectedProviderUnavailableError):
		return restRouterReply{status: failedRelayStatus(relayResult), code: RouterReplyProviderUnavailable, message: "The selected provider cannot be asked."}
	case errors.Is(err, routersession.PairingListEmptyError):
		return restRouterReply{status: http.StatusServiceUnavailable, code: RouterReplyNoProviders, message: "No provider can serve this request."}
	}
	return restRouterReply{status: failedRelayStatus(relayResult), code: RouterReplyRouterFault, message: "The router could not complete this request."}
}

// restTimedOutMessage is the sentence of the router's 504: it names the request's timeout when the
// router knows it.
func restTimedOutMessage(cf *common.ClientFacingError) string {
	if cf.Timeout > 0 {
		return "No provider answered this request within " + cf.Timeout.String() + "."
	}
	return "No provider answered this request within its timeout."
}

// answerRESTMethodNotAllowed answers a request in a method the spec has no collection for (decision
// R-D4; HEAD too, MAG-3525): 405, Allow with the methods the path is served with, Router-Guid, and
// REQUEST_REFUSED. No provider is asked. A HEAD reply carries the status and the headers only.
// handled is false for any other error.
func answerRESTMethodNotAllowed(ctx context.Context, fiberCtx *fiber.Ctx, err error, chainID string) (handled bool, sendErr error) {
	if !errors.Is(err, common.APINotSupportedError) {
		return false, nil
	}
	var allow []string
	var notAllowed *RESTMethodNotAllowedError
	if errors.As(err, &notAllowed) {
		allow = notAllowed.Allow
	}
	guidValue, _ := utils.GetUniqueIdentifier(ctx)
	guid := strconv.FormatUint(guidValue, 10)
	utils.FormatError("api method is not supported", err, utils.LogAttr("GUID", guid))
	common.LogCodedError("REST method not found", errors.New("unsupported REST method"), common.RouterErrorNodeEndpointNotFound, chainID, common.ErrorOrigin{APIInterface: "rest", Source: common.ErrorSourceClient}, 0, "", utils.LogAttr("GUID", guid))
	fiberCtx.Set(fiber.HeaderAllow, strings.Join(allow, ", "))
	fiberCtx.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
	fiberCtx.Set(common.GUID_HEADER_NAME, guid)
	fiberCtx.Status(fiber.StatusMethodNotAllowed)
	message := "This path is not served with HTTP " + fiberCtx.Method() + "."
	return true, fiberCtx.Send(ConvertToRestRouterError(RouterReplyRequestRefused, message, map[string]string{"guid": guid}))
}

// restFrameworkErrorHandler answers what the web framework refuses before any REST handler runs. A
// body over the size limit is the router's refusal of the request: 400 and REQUEST_REFUSED, where the
// framework answered 413 with a plain-text body. Anything else keeps the framework's own answer.
func restFrameworkErrorHandler(fiberCtx *fiber.Ctx, err error) error {
	if !errors.Is(err, fiber.ErrRequestEntityTooLarge) {
		return fiber.DefaultErrorHandler(fiberCtx, err)
	}
	guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
	limit := fiberCtx.App().Config().BodyLimit
	utils.FormatInfo("REST request refused: its body is over the size limit",
		utils.LogAttr("GUID", guid),
		utils.LogAttr("method", fiberCtx.Method()),
		utils.LogAttr("path", fiberCtx.Path()),
		utils.LogAttr("body_limit_bytes", limit),
	)
	fiberCtx.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
	fiberCtx.Set(common.GUID_HEADER_NAME, guid)
	fiberCtx.Status(fiber.StatusBadRequest)
	message := "The request body is larger than the " + strconv.Itoa(limit) + " bytes the router accepts."
	return fiberCtx.Send(ConvertToRestRouterError(RouterReplyRequestRefused, message, map[string]string{"guid": guid}))
}
