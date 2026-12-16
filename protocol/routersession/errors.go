package routersession

import (
	"errors"

	"github.com/magma-Devs/smart-router/protocol/common"
)

var ( // Consumer Side Errors
	// PairingListEmptyError, ConsistencyPreValidationError, SelectedProviderUnavailableError and
	// SelectedProviderAlreadyFailedError are refusals the router makes itself: a gRPC request that
	// ends on one is answered with its text alone (common.RouterSentence), unless the refusal around
	// it carries a sentence of its own (common.WithRouterSentence), which is then the one answered.
	PairingListEmptyError                 = common.NewRouterSentence("No pairings available.") // client could not connect to any provider.
	UnreachableCodeError                  = errors.New("Should not get here.")
	AllProviderEndpointsDisabledError     = errors.New("All endpoints are not available.") // a provider is completely unresponsive all endpoints are not available
	MaximumNumberOfSessionsExceededError  = errors.New("Provider reached maximum number of active sessions.")
	MaxComputeUnitsExceededError          = errors.New("Consumer is trying to exceed the maximum number of compute units available.")
	EpochMismatchError                    = errors.New("Tried to Report to an older epoch")
	AddressIndexWasNotFoundError          = errors.New("address index was not found in list")
	LockMisUseDetectedError               = errors.New("Faulty use of locks detected")
	SessionIsAlreadyBlockListedError      = errors.New("Session is already in block list")
	NegativeComputeUnitsAmountError       = errors.New("Tried to subtract to negative compute units amount")
	ReportAndBlockProviderError           = errors.New("Report and block the provider")
	BlockProviderError                    = errors.New("Block the provider")
	SessionOutOfSyncError                 = errors.New("Session went out of sync with the provider") // do no change the name, before also fixing the consumerSessionManager.ts file as it relies on the error message
	SendRelayError                        = errors.New("Failed To Send Relay")
	ContextDoneNoNeedToLockSelectionError = errors.New("Context deadline exceeded while trying to lock selection")
	BlockEndpointError                    = errors.New("Block the endpoint")
	ConsistencyPreValidationError         = common.NewRouterSentence("endpoint failed pre-request consistency validation")
	// The two outcomes of `router-select-provider`, kept apart because "not a provider
	// here" and "already failed" call for different reactions. Each refusal that wraps one
	// carries its own sentence for the caller (common.WithRouterSentence), such as "Selected
	// provider not available" or "Selected provider cannot be retried", and a gRPC caller reads
	// that sentence, not this text.
	SelectedProviderUnavailableError   = common.NewRouterSentence("Header-selected provider is not a valid provider for this request")
	SelectedProviderAlreadyFailedError = common.NewRouterSentence("Header-selected provider has already failed for this request")
	// SelectedProviderNotConfiguredError marks the one SelectedProviderUnavailableError that is the
	// caller's mistake: the router-select-provider name is none of the router's providers at all,
	// primary or backup, in any letter case (MAG-3800). GetSessions returns it wrapped together with
	// SelectedProviderUnavailableError, so everything that stops on a pinned refusal still does. Its
	// text is the whole sentence the listeners give the caller.
	SelectedProviderNotConfiguredError = errors.New("Selected provider is not configured")
	// ProvidersBlockedByCallerError marks the one PairingListEmptyError that is the caller's own
	// doing: the request's router-providers-block names every provider that could serve it, so no
	// provider was left to ask (MAG-5255). GetSessions returns it wrapped around the empty-pool error
	// (providersBlockedByCaller), whose text it keeps word for word, so everything that stops on an
	// empty pool still does. The REST listener answers it as a refused request (MAG-5255); the
	// JSON-RPC and Tendermint RPC listeners as a provider that cannot be asked, PROVIDER_UNAVAILABLE
	// (MAG-5247, Part I R-C); gRPC and GraphQL as a router with no provider.
	ProvidersBlockedByCallerError = errors.New("the request's router-providers-block excludes every provider that could serve it")
)

// providersBlockedByCaller is an empty-pool error the caller's own router-providers-block caused. It
// is the wrapped error, word for word (Error, Unwrap), and also ProvidersBlockedByCallerError (Is).
type providersBlockedByCaller struct {
	err error
}

func (e *providersBlockedByCaller) Error() string { return e.err.Error() }

func (e *providersBlockedByCaller) Unwrap() error { return e.err }

func (e *providersBlockedByCaller) Is(target error) bool {
	return target == ProvidersBlockedByCallerError
}

// SessionOutOfSyncGRPCCode is the gRPC status code used when wrapping SessionOutOfSyncError
// as a gRPC status error. This value was historically derived from the cosmos SDK error code (677).
const SessionOutOfSyncGRPCCode = 677
