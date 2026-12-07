package rpcsmartrouter

import (
	"errors"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
)

// noProvidersForAddonSentence is the refusal's sentence: the start of its text, its log line, and
// all a gRPC client is answered with (common.RouterSentence).
const noProvidersForAddonSentence = "No Providers For Addon"

// noProvidersForAddonError is selection's refusal of a request whose add-on no provider serves.
// Its text is the `No Providers For Addon` error the client reads, and it unwraps to
// PairingListEmptyError. Every selection attempt returns one; the request writes the line once,
// when it ends on it with no reply from any provider (writeNoProvidersForAddon), so the alert that
// counts the line counts requests no provider of the add-on answered.
type noProvidersForAddonError struct {
	error
	cause error
	attrs []utils.Attribute
}

func newNoProvidersForAddonError(cause error, attrs ...utils.Attribute) error {
	return &noProvidersForAddonError{
		error: utils.FormatErrorSilent(noProvidersForAddonSentence, cause, attrs...),
		cause: cause,
		attrs: attrs,
	}
}

func (e *noProvidersForAddonError) Unwrap() error { return e.error }

// RouterSentence is the refusal's sentence without the attempt's fields (common.RouterSentence).
func (e *noProvidersForAddonError) RouterSentence() string { return noProvidersForAddonSentence }

var _ common.RouterSentence = (*noProvidersForAddonError)(nil)

// writeNoProvidersForAddon writes `No Providers For Addon` at ERROR for a request that ended on
// that refusal, with the fields of the attempt that returned it. SendParsedRelay calls it only
// when no attempt has a result: a request whose add-on provider answered, even with an error, ends
// on that answer. Any other error writes nothing.
func writeNoProvidersForAddon(err error) {
	var refusal *noProvidersForAddonError
	if errors.As(err, &refusal) {
		utils.FormatError(noProvidersForAddonSentence, refusal.cause, refusal.attrs...)
	}
}
