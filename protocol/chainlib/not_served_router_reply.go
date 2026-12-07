package chainlib

import (
	"errors"

	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// NotServedRouterReplyCode is the router's own error for a request no provider served, read from the
// error its relay ended with, cause:
//
//   - PROVIDER_UNAVAILABLE: the provider the request named, with router-select-provider or as a
//     sticky session's fleet claim, cannot be asked (routersession.SelectedProviderUnavailableError,
//     decision D16);
//   - NO_PROVIDERS: no provider can serve the request (routersession.PairingListEmptyError), and the
//     request was sent to none (nothingSent);
//   - NO_PROVIDER_ANSWER: anything else.
//
// It is the one reading of these errors: the reply to a JSON-RPC or Tendermint RPC write that was
// not sent and the gRPC listener's own reply both take it (MAG-5232, MAG-5131), so the two never name
// the same failure differently.
func NotServedRouterReplyCode(cause error, nothingSent bool) RouterReplyCode {
	switch {
	case errors.Is(cause, routersession.SelectedProviderUnavailableError):
		return RouterReplyProviderUnavailable
	case nothingSent && errors.Is(cause, routersession.PairingListEmptyError):
		return RouterReplyNoProviders
	default:
		return RouterReplyNoProviderAnswer
	}
}
