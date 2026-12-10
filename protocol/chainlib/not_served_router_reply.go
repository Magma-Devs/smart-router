package chainlib

import (
	"errors"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// NotServedRouterReplyCode is the router's own error for a request no provider served, read from the
// error its relay ended with, cause:
//
//   - PROVIDER_UNAVAILABLE: the provider the request named, with router-select-provider or as a
//     sticky session's fleet claim, cannot be asked (routersession.SelectedProviderUnavailableError),
//     or has already failed this request (routersession.SelectedProviderAlreadyFailedError), as a
//     provider the request's own router-providers-block names has (decision D16);
//   - NO_PROVIDERS: no provider can serve the request, and the request was sent to none
//     (nothingSent): none is left in the pool (routersession.PairingListEmptyError), every endpoint
//     is disabled (routersession.AllProviderEndpointsDisabledError), or every one is too far behind
//     the chain tip (routersession.ConsistencyPreValidationError). A JSON gRPC request the router
//     could build for no provider (common.GRPCRequestNotSentError) says itself that no node received
//     it;
//   - NO_PROVIDER_ANSWER: anything else.
//
// It is the reading of these errors that the reply to a JSON-RPC or Tendermint RPC write that was
// not sent and the gRPC listener's own replies both take (MAG-5232, MAG-5131). One error is read
// apart before it: a router-providers-block that excludes every provider, which JSON-RPC and
// Tendermint RPC answer PROVIDER_UNAVAILABLE (MAG-5247) and gRPC as NO_PROVIDERS here
// (routersession.ProvidersBlockedByCallerError).
func NotServedRouterReplyCode(cause error, nothingSent bool) RouterReplyCode {
	if code, named := notServedNamedCode(cause, nothingSent); named {
		return code
	}
	return RouterReplyNoProviderAnswer
}

// notServedNamedCode is the router error cause names itself (NotServedRouterReplyCode), and named
// false when it names none.
func notServedNamedCode(cause error, nothingSent bool) (code RouterReplyCode, named bool) {
	switch {
	case errors.Is(cause, routersession.SelectedProviderUnavailableError), errors.Is(cause, routersession.SelectedProviderAlreadyFailedError):
		return RouterReplyProviderUnavailable, true
	case errors.Is(cause, common.GRPCRequestNotSentError):
		return RouterReplyNoProviders, true
	case nothingSent && (errors.Is(cause, routersession.PairingListEmptyError) ||
		errors.Is(cause, routersession.AllProviderEndpointsDisabledError) ||
		errors.Is(cause, routersession.ConsistencyPreValidationError)):
		return RouterReplyNoProviders, true
	}
	return RouterReplyCode{}, false
}
