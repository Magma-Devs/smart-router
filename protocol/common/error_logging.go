package common

import (
	"encoding/json"
	"sync/atomic"

	"github.com/magma-Devs/smart-router/utils"
)

// ErrorMetricsCallback is a function that gets called on every classified error for metrics tracking.
// Registered via SetErrorMetricsCallback from the metrics package during initialization. apiInterface
// and source are the error's ErrorOrigin (MAG-5598).
type ErrorMetricsCallback func(errorCode uint32, errorName string, errorCategory string, retryable bool, chainID string, apiInterface string, source ErrorSource)

// errorMetricsCallbackPtr holds the registered metrics callback. It is loaded on
// every classified error (high-QPS path) and stored only at init / in tests, so
// it uses an atomic pointer to avoid the RWMutex reader-lock CAS on the hot path.
var errorMetricsCallbackPtr atomic.Pointer[ErrorMetricsCallback]

// SetErrorMetricsCallback registers a callback for error metrics (e.g., Prometheus counter).
// Called once during application initialization from the metrics package.
// Passing nil clears the callback (used by tests).
func SetErrorMetricsCallback(cb ErrorMetricsCallback) {
	if cb == nil {
		errorMetricsCallbackPtr.Store(nil)
		return
	}
	errorMetricsCallbackPtr.Store(&cb)
}

// buildCodedAttrs assembles the structured log attributes for a classified error.
func buildCodedAttrs(routerError *RouterError, chainID string, chainErrorCode int, chainErrorMessage string, attributes ...utils.Attribute) []utils.Attribute {
	codedAttrs := []utils.Attribute{
		{Key: "error_code", Value: routerError.Code},
		{Key: "error_name", Value: routerError.Name},
		{Key: "error_category", Value: routerError.Category.String()},
		{Key: "retryable", Value: routerError.Retryable},
	}
	if chainErrorCode != 0 {
		codedAttrs = append(codedAttrs, utils.Attribute{Key: "chain_error_code", Value: chainErrorCode})
	}
	if chainErrorMessage != "" {
		codedAttrs = append(codedAttrs, utils.Attribute{Key: "chain_error_message", Value: chainErrorMessage})
	}
	if chainID != "" {
		codedAttrs = append(codedAttrs, utils.Attribute{Key: "chain_id", Value: chainID})
	}
	return append(codedAttrs, attributes...)
}

// EmitErrorMetric fires the registered metrics callback for a classified error
// without emitting any log line. Prefer LogCodedError for the
// common case; use this directly only when the caller has already logged (or
// is about to log) the same failure via a different path and needs to ensure
// the Prometheus counter is still incremented exactly once.
//
// Uses an atomic pointer load — no locks on the hot classification path.
func EmitErrorMetric(routerError *RouterError, chainID string, origin ErrorOrigin) {
	cb := errorMetricsCallbackPtr.Load()
	if cb == nil {
		return
	}
	source := origin.Source
	if source == "" {
		// An origin with no source is a client's, as an untagged ctx is (ErrorSourceOf): every
		// series carries a source.
		source = ErrorSourceClient
	}
	(*cb)(routerError.Code, routerError.Name, routerError.Category.String(), routerError.Retryable, chainID, origin.APIInterface, source)
}

// LogCodedError logs an error at Error level with a classified RouterError, auto-populating
// structured fields and invoking the metrics callback if registered.
//
// Parameters:
//   - description: human-readable context (e.g., "relay to provider failed")
//   - err: the original error
//   - routerError: the classified RouterError (nil defaults to RouterErrorUnknown)
//   - chainID: the chain ID for metrics labels (may be empty)
//   - origin: the attempt's interface and who sent it, for metrics labels
//   - chainErrorCode: the original error code from the node (0 if not applicable)
//   - chainErrorMessage: the original error message from the node (may be empty)
//   - attributes: additional structured log attributes
func LogCodedError(description string, err error, routerError *RouterError, chainID string, origin ErrorOrigin, chainErrorCode int, chainErrorMessage string, attributes ...utils.Attribute) error {
	if routerError == nil {
		routerError = RouterErrorUnknown
	}
	EmitErrorMetric(routerError, chainID, origin)
	return LogCodedErrorLine(description, err, routerError, chainID, chainErrorCode, chainErrorMessage, attributes...)
}

// LogCodedErrorLine writes LogCodedError's line and counts nothing: for a failure that is counted
// once elsewhere, such as an attempt, which the sender counts.
func LogCodedErrorLine(description string, err error, routerError *RouterError, chainID string, chainErrorCode int, chainErrorMessage string, attributes ...utils.Attribute) error {
	if routerError == nil {
		routerError = RouterErrorUnknown
	}
	return utils.FormatError(description, err, buildCodedAttrs(routerError, chainID, chainErrorCode, chainErrorMessage, attributes...)...)
}

// LogCodedNodeAnswer logs a classified node error at DEBUG level, with the same structured
// fields and the same metrics callback as LogCodedError.
//
// For the replies where the node processed the request and refused it — a not-found, a pruned
// height, a rejected transaction — ERROR is the wrong level. On REST those are routine: every
// status outside 2xx is a node error, and the dominant REST read is a client polling for a
// transaction that has not landed yet, so an ERROR line per attempt (with the request payload
// attached) is emitted at request rate and buries the failures an operator needs to see. The
// metric still fires, so nothing stops being counted; only the level changes.
//
// The results manager writes every node error reply with it, whoever is to blame: the request's
// relay_end records the attempt, and the fleet Loki counts those per request
// (smartrouter_relay_errors, smartrouter_relay_first_failed_attempt).
func LogCodedNodeAnswer(description string, err error, routerError *RouterError, chainID string, origin ErrorOrigin, chainErrorCode int, chainErrorMessage string, attributes ...utils.Attribute) {
	if routerError == nil {
		routerError = RouterErrorUnknown
	}
	EmitErrorMetric(routerError, chainID, origin)
	LogCodedNodeAnswerLine(description, err, routerError, chainID, chainErrorCode, chainErrorMessage, attributes...)
}

// LogCodedNodeAnswerLine writes LogCodedNodeAnswer's debug line and counts nothing: for an attempt
// the router never sent, which its sender counts.
func LogCodedNodeAnswerLine(description string, err error, routerError *RouterError, chainID string, chainErrorCode int, chainErrorMessage string, attributes ...utils.Attribute) {
	if routerError == nil {
		routerError = RouterErrorUnknown
	}
	attrs := buildCodedAttrs(routerError, chainID, chainErrorCode, chainErrorMessage, attributes...)
	if err != nil {
		attrs = append(attrs, utils.Attribute{Key: "error", Value: err.Error()})
	}
	utils.FormatDebug(description, attrs...)
}

// ExtractJSONRPCErrorCode extracts the error code from a JSON-RPC error response body.
// Returns 0 if the body is not a valid JSON-RPC error.
func ExtractJSONRPCErrorCode(data []byte) int {
	var result struct {
		Error *struct {
			Code int `json:"code"`
		} `json:"error,omitempty"`
	}
	if json.Unmarshal(data, &result) == nil && result.Error != nil {
		return result.Error.Code
	}
	return 0
}
