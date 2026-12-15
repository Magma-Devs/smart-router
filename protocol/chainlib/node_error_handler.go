package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"

	"github.com/goccy/go-json"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"google.golang.org/grpc/status"

	"github.com/itchyny/gojq"
	"github.com/magma-Devs/smart-router/utils"
)

// NewSolanaNonRetryableError creates an error wrapping a RouterError with non-retryable classification.
func NewSolanaNonRetryableError(err error) error {
	return common.NewRouterError(common.RouterErrorChainSolanaMissingLongTerm, err.Error())
}

// ExtractNodeErrorDetails extracts the numeric error code and canonical message from a node error.
// It handles three error shapes in priority order:
//  1. HTTP-wrapped JSON-RPC body  — extracts .error.code / .error.message
//  2. gRPC status                 — extracts status code and description
//  3. Raw HTTP status code        — extracts the HTTP status integer
//
// "HTTP-wrapped" means either HTTP error the router produces: rpcclient.HTTPError from the
// chainlib proxies and *routersession.HTTPStatusError from the direct senders (see httpErrorParts).
// The direct one used to reach none of the three steps, so a direct-path 5xx carrying a JSON-RPC
// error body was classified by its status line alone and its body's code was never read.
//
// The priority is strict: each step returns on success so a later step cannot
// overwrite an earlier extraction. In particular, a JSON-RPC error body inside
// an rpcclient.HTTPError must NOT be overwritten by the HTTP status code —
// downstream classification relies on the structured JSON-RPC code.
//
// Falls back to (0, err.Error()) when none of the above apply.
//
// MAG-1666 — HTTP status digits must reach the classifier
// -------------------------------------------------------
// Step 1 returns the JSON-RPC body's code and message, which is correct when
// the body carries a standard JSON-RPC error code (e.g. -32601 method not
// found in an HTTP 200 reply). But some upstreams (geth/erigon/nethermind
// when their own HTTP layer rejects the request, and L7 proxies configured
// to emit JSON error pages) return HTTP 4xx/5xx with a JSON-RPC error body
// whose code is meaningless (-1, 0, or a vendor-specific number). For those,
// the HTTPStatusContains(N) classifier rules in error_classifier.go are the
// authoritative source of the retry/non-retry verdict — but they only fire
// when the digits "N" appear in the synthesised errorMessage.
//
// We therefore prefix "HTTP <status>: " when the wrapped error is either HTTP
// error type with a non-2xx status. The body's JSON-RPC code is
// still returned as errorCode, so Tier-1 CodeEquals matchers (e.g.
// CodeEquals(-32601)) still win when they're applicable — they're evaluated
// before HTTPStatusContains. The prefix only changes the outcome for
// generic/unknown body codes where the HTTPStatusContains predicate is
// supposed to drive classification but currently sees a message without
// the digit. See BUGS/JIRA_DRAFT_HTTP_404_CLASSIFIER_BUG.md and
// BUGS/JIRA_DRAFT_HTTP_413_CLASSIFIER_BUG.md in smart-router-automation.
func ExtractNodeErrorDetails(nodeError error) (errorCode int, errorMessage string) {
	errorMessage = nodeError.Error()

	// 1. HTTP-wrapped JSON-RPC body — the richest source, check first.
	if jsonMsg := TryRecoverNodeErrorFromClientError(nodeError); jsonMsg != nil && jsonMsg.Error != nil {
		if jsonMsg.Error.Message != "" {
			// With an internal error's data, as the reply's reader reads it inside a 2xx:
			// CometBFT answers a GET URI request's failure with HTTP 500 and the same body (MAG-5325).
			errorMessage = common.JSONRPCErrorText(jsonMsg.Error.Code, jsonMsg.Error.Message, jsonMsg.Error.Data)
		}
		// When the wrapping HTTPError carries a non-2xx status, prepend it
		// so HTTPStatusContains(N) can fire. CodeEquals matchers run before
		// HTTPStatusContains, so a real JSON-RPC code like -32601 still
		// wins; the prefix only affects generic body codes (-1, 0, vendor-
		// specific) where the HTTP status is the authoritative signal.
		if statusCode, _, ok := httpErrorParts(nodeError); ok {
			if statusCode < 200 || statusCode >= 300 {
				errorMessage = fmt.Sprintf("HTTP %d: %s", statusCode, errorMessage)
			}
		}
		return jsonMsg.Error.Code, errorMessage
	}

	// 2. gRPC status — second priority.
	if st, ok := status.FromError(nodeError); ok {
		if st.Message() != "" {
			errorMessage = st.Message()
		}
		return int(st.Code()), errorMessage
	}

	// 3. Raw HTTP status code — last resort (no structured body recovered).
	if statusCode, _, ok := httpErrorParts(nodeError); ok {
		return statusCode, errorMessage
	}

	return 0, errorMessage
}

// ClassifyNodeError classifies a node error into a RouterError using the error registry.
// It extracts error codes and messages from JSON-RPC, gRPC, and HTTP errors,
// then delegates to common.ClassifyError for two-tier classification.
//
// Parameters:
//   - nodeError: the error from the node
//   - chainFamily: the chain family for Tier 2 lookups (use -1 if unknown)
//   - transport: the transport type for Tier 1 generic matcher partitioning
func ClassifyNodeError(nodeError error, chainFamily common.ChainFamily, transport common.TransportType) *common.RouterError {
	classified, _, _ := ClassifyNodeErrorWithDetails(nodeError, chainFamily, transport)
	return classified
}

// ClassifyNodeErrorWithDetails is like ClassifyNodeError but also returns the numeric
// error code and inner error message extracted from the raw node error. Callers that
// emit structured logs should prefer this so they don't lose the precise code/message
// that classification already computed. Returns (nil, 0, "") when nodeError is nil.
func ClassifyNodeErrorWithDetails(nodeError error, chainFamily common.ChainFamily, transport common.TransportType) (*common.RouterError, int, string) {
	return ClassifyNodeErrorWithDetailsIn(nodeError, common.FamilyScope(chainFamily), transport)
}

// ClassifyNodeErrorWithDetailsIn is ClassifyNodeErrorWithDetails for a chain known by its scope
// (common.ChainScopeOf), as common.ClassifyErrorIn is common.ClassifyError's.
func ClassifyNodeErrorWithDetailsIn(nodeError error, scope common.ChainScope, transport common.TransportType) (*common.RouterError, int, string) {
	if nodeError == nil {
		return nil, 0, ""
	}
	connError := common.DetectConnectionError(nodeError)
	errorCode, errorMessage := ExtractNodeErrorDetails(nodeError)
	return common.ClassifyErrorIn(connError, scope, transport, errorCode, errorMessage), errorCode, errorMessage
}

// IsUnsupportedMethodError checks if an error indicates an unsupported method.
// Uses the error registry's SubCategory classification for a unified check across
// all transports (JSON-RPC, REST, gRPC) and all pattern types (codes, messages).
func IsUnsupportedMethodError(nodeError error) bool {
	if nodeError == nil {
		return false
	}

	// Classify using the registry — checks codes, messages, and HTTP/gRPC status
	for _, transport := range []common.TransportType{common.TransportJsonRPC, common.TransportREST, common.TransportGRPC} {
		classified := ClassifyNodeError(nodeError, -1, transport)
		if classified != nil && classified.SubCategory.IsUnsupportedMethod() {
			return true
		}
	}

	return false
}

// IsUnsupportedMethodErrorType checks if an error wraps a RouterError with unsupported method SubCategory.
func IsUnsupportedMethodErrorType(err error) bool {
	if le := common.AsRouterError(err); le != nil {
		return le.SubCategory.IsUnsupportedMethod()
	}
	return false
}

// IsSolanaNonRetryableError checks if an error indicates a Solana error that should not be retried.
// Covers -32009 (missing in long-term storage) and -32602 (invalid params).
// Note: -32007 (ledger jump) IS retryable as another provider may have the data.
func IsSolanaNonRetryableError(nodeError error) bool {
	if nodeError == nil {
		return false
	}
	classified := ClassifyNodeError(nodeError, common.ChainFamilySolana, common.TransportJsonRPC)
	switch classified {
	case common.RouterErrorChainSolanaMissingLongTerm, common.RouterErrorUserInvalidParams:
		return true
	}
	return false
}

// IsSolanaNonRetryableErrorType checks if an error wraps a non-retryable RouterError.
func IsSolanaNonRetryableErrorType(err error) bool {
	if le := common.AsRouterError(err); le != nil {
		return !le.Retryable
	}
	return false
}

// ShouldRetryError determines if an error should trigger retry attempts.
// Convenience wrapper that uses default chain family and transport.
// Prefer ShouldRetryErrorWithContext when chain/transport info is available.
func ShouldRetryError(err error) bool {
	return ShouldRetryErrorWithContext(err, -1, common.TransportJsonRPC)
}

// ShouldRetryErrorWithContext determines if an error should trigger retry attempts,
// using chain family and transport for accurate Tier 2 classification.
func ShouldRetryErrorWithContext(err error, chainFamily common.ChainFamily, transport common.TransportType) bool {
	if err == nil {
		return false
	}

	// A call type the router does not serve is refused the same by every provider (MAG-5133).
	if errors.Is(err, common.UnservedGRPCCallError) {
		return false
	}
	// A refused HTTP request is a transport rate limit even when its JSON-RPC
	// body reuses a permanent code such as -32005. Another provider may answer.
	if errors.Is(err, common.StatusCodeError429) {
		return true
	}

	// Check wrapped error types (these wrap the original error with retry intent)
	if IsUnsupportedMethodErrorType(err) {
		return false
	}
	if IsSolanaNonRetryableErrorType(err) {
		return false
	}

	// Classify using the registry with chain-specific and transport-specific matchers
	classified := ClassifyNodeError(err, chainFamily, transport)
	if classified != nil && classified != common.RouterErrorUnknown {
		// Unsupported methods are never retried regardless of Retryable flag
		if classified.SubCategory.IsUnsupportedMethod() {
			return false
		}
		return classified.Retryable
	}

	// Unknown errors — allow retry
	return true
}

// genericErrorHandler names the node at nodeURL, when it is set, in the errors it logs and returns
// (named).
type genericErrorHandler struct {
	nodeName, nodeURL string
}

// named is err with the node named as relay_end names an upstream: its provider's name, or its
// url's fingerprint, where Go names its host (metrics.NodeError). The error is classified as the
// node gave it: errors.Is and errors.As reach it through the name, a type switch does not.
func (geh *genericErrorHandler) named(err error) error {
	if geh == nil || geh.nodeURL == "" {
		return err
	}
	return metrics.NodeError(err, geh.nodeName, geh.nodeURL)
}

func (geh *genericErrorHandler) handleConnectionError(err error) error {
	// Generic error message
	genericMsg := "Provider Side Failed Sending Message"

	// Only shapes common.DetectConnectionError does not name get here: handleAndClassify calls this
	// on its Unknown branch alone, and the timeouts, refusals, EOF, DNS failures and the
	// http-served-as-https reply are classified there first (MAG-4242), as connection RouterErrors.
	switch {
	case err == net.ErrWriteToConnected:
		return utils.FormatProduction(genericMsg+", Reason: Write to connected connection", nil)
	case err == net.ErrClosed:
		return utils.FormatProduction(genericMsg+", Reason: Operation on closed connection", nil)
	}

	if _, ok := err.(*net.OpError); ok {
		// Handle the OpError cases the detector does not name without exposing specific details
		return utils.FormatProduction(genericMsg+", Reason: Network operation error", nil)
	}

	// Mask IP addresses and potential secrets in the error message, and check if any secret was found
	maskedError, foundSecret := maskSensitiveInfo(geh.named(err).Error())
	if foundSecret {
		// Log or handle the case when a secret was found, if necessary
		utils.FormatProduction(genericMsg+maskedError, nil)
	}
	return nil
}

// ipAddressPattern masks IPv4 addresses in node errors. Compiled once: maskSensitiveInfo runs on
// every node error the router formats, and compiling the pattern per call was the costliest part
// of that path (MAG-4244).
var ipAddressPattern = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)

func maskSensitiveInfo(errMsg string) (string, bool) {
	foundSecret := false

	// Mask IP addresses
	if ipAddressPattern.MatchString(errMsg) {
		foundSecret = true
		errMsg = ipAddressPattern.ReplaceAllString(errMsg, "[IP_ADDRESS]")
	}

	return errMsg, foundSecret
}

// handleGenericErrors handles connection-level and deadline errors, masking sensitive info.
// It returns nil for any error that doesn't match a known connection pattern (not a deadline,
// net.OpError, url.Error, DNSError, or secret-containing message). The nil return is intentional:
// the caller (handleAndClassify) falls back to returning the original error unchanged when nil
// is received, preserving pre-existing behavior for unrecognised error shapes.
func (geh *genericErrorHandler) handleGenericErrors(ctx context.Context, nodeError error) error {
	if nodeError == context.DeadlineExceeded || ctx.Err() == context.DeadlineExceeded {
		return utils.FormatProduction("Provider Failed Sending Message", common.ContextDeadlineExceededError)
	}
	retError := geh.handleConnectionError(nodeError)
	if retError != nil {
		// printing the original error as  it was masked for the consumer to not see the private information such as ip address etc..
		utils.FormatProduction("Original Node Error", geh.named(nodeError))
	}
	return retError
}

func (geh *genericErrorHandler) HandleStatusError(statusCode int, strict bool) error {
	return rpcclient.ValidateStatusCodes(statusCode, strict)
}

func (geh *genericErrorHandler) HandleJSONFormatError(replyData []byte) error {
	_, err := gojq.Parse(string(replyData))
	if err != nil {
		return utils.FormatError("Rest reply is not in JSON format", err, utils.Attribute{Key: "reply.Data", Value: string(replyData)})
	}
	return nil
}

func (geh *genericErrorHandler) ValidateRequestAndResponseIds(nodeMessageID json.RawMessage, replyMsgID json.RawMessage) error {
	reqId, idErr := rpcInterfaceMessages.IdFromRawMessage(nodeMessageID)
	if idErr != nil {
		return fmt.Errorf("failed parsing ID %s", idErr.Error())
	}

	// Allow empty/missing response ID for non-standard JSON-RPC implementations (e.g., XRPL/Ripple)
	// Some chains don't follow JSON-RPC 2.0 spec strictly and omit the ID field in responses
	//
	// TODO: In the future, add a spec-level parameter (e.g., in api_collection or as an add-on flag)
	// to explicitly declare when a chain allows non-standard JSON-RPC responses. This validation
	// function should check that parameter instead of auto-detecting missing IDs.
	// Example: "allow_missing_response_id": true in the spec's collection_data
	// Not implemented now because it requires a software upgrade on-chain (spec schema change)
	// and governance approval to update existing specs.
	if len(replyMsgID) == 0 || string(replyMsgID) == "null" || string(replyMsgID) == "[]" {
		return nil // Skip ID validation when response has no ID
	}

	respId, idErr := rpcInterfaceMessages.IdFromRawMessage(replyMsgID)
	if idErr != nil {
		return fmt.Errorf("failed parsing ID %s", idErr.Error())
	}
	if reqId != respId {
		return fmt.Errorf("ID mismatch error")
	}
	return nil
}

// httpErrorParts returns the status and body of either HTTP error the router produces:
// rpcclient.HTTPError, from the chainlib proxies, and *routersession.HTTPStatusError, from the
// direct senders. Both are matched by type, not through wrapping, as the rpcclient one always
// was: an error the direct path already classified and wrapped keeps the verdict it was given.
func httpErrorParts(err error) (statusCode int, body []byte, ok bool) {
	switch httpError := err.(type) {
	case rpcclient.HTTPError:
		return httpError.StatusCode, httpError.Body, true
	case *routersession.HTTPStatusError:
		if httpError != nil {
			return httpError.StatusCode, httpError.Body, true
		}
	}
	return 0, nil, false
}

func TryRecoverNodeErrorFromClientError(nodeErr error) *rpcclient.JsonrpcMessage {
	// try to parse node error as json message
	_, body, ok := httpErrorParts(nodeErr)
	if ok {
		jsonMessage := &rpcclient.JsonrpcMessage{}
		err := json.Unmarshal(body, jsonMessage)
		if err == nil {
			utils.FormatDebug("Successfully recovered HTTPError to node message", utils.LogAttr("jsonMessage", jsonMessage))
			return jsonMessage
		}
	}
	return nil
}

// emitClassificationTelemetry emits structured log + metric for a node
// failure, respecting the single-log invariant: if a downstream handler
// already logged the same failure via a different path (e.g.
// FormatProduction inside handleGenericErrors), we emit the metric
// only and skip our structured log so each failure produces at most one
// log line.
//
// Passing alreadyLoggedElsewhere=true is the "metric-only" path; passing
// false is the "log + metric" path.
func emitClassificationTelemetry(nodeError error, classified *common.RouterError, chainID string, origin common.ErrorOrigin, errorCode int, errorMessage string, alreadyLoggedElsewhere bool) {
	if alreadyLoggedElsewhere {
		common.EmitErrorMetric(classified, chainID, origin)
		return
	}
	_ = common.LogCodedError("provider node error", nodeError, classified, chainID, origin, errorCode, errorMessage)
}

// handleAndClassify is the shared error handling path for all transports.
// It composes three steps:
//
//  1. Classify — extract code/message and resolve to a *RouterError.
//  2. Route    — classified errors return immediately wrapped; Unknown
//     errors fall through to handleGenericErrors for IP masking /
//     transport-specific handling.
//  3. Emit telemetry — log+metric for a failure, exactly once per failure
//     (see emitClassificationTelemetry for the single-log invariant).
//
// The Unknown branch is load-bearing: handleGenericErrors may log via
// FormatProduction for recognised connection shapes, and its return
// value controls whether the caller falls back to the raw error. Callers
// of HandleNodeError treat a nil return as "fall back to raw err" — see
// jsonRPC.go: `if parsedError != nil { return parsedError } return err`.
func handleAndClassify(ctx context.Context, nodeError error, transport common.TransportType, chainFamily common.ChainFamily, chainID string, apiInterface string, geh *genericErrorHandler) error {
	// Step 1: classify. Use the details variant so log/metric carries the
	// real JSON-RPC / gRPC / HTTP code and the inner error message.
	classified, errorCode, errorMessage := ClassifyNodeErrorWithDetails(nodeError, chainFamily, transport)
	// Who sent the attempt is the ctx's tag: the router's own checks tag theirs (MAG-5598).
	origin := common.ErrorOriginOf(ctx, apiInterface)

	// Step 2 + 3 (classified path): log + metric here, wrap, return.
	// handleGenericErrors is not reached on this branch.
	// The log line and the error returned name the node as the handler names it; the classification
	// above read the error as the node gave it.
	named := geh.named(nodeError)
	errorMessage = common.NodeAddressAsIn(named, errorMessage)
	if classified != common.RouterErrorUnknown {
		emitClassificationTelemetry(named, classified, chainID, origin, errorCode, errorMessage, false /* not already logged */)
		if sendRefusal(nodeError) != nil {
			// A node refusing the router keeps its status and body reachable behind the verdict, for
			// a verification's refusal path (NodeRefusal, MAG-6269). The text is the same.
			return common.NewRouterErrorWrapping(classified, named)
		}
		return common.NewRouterError(classified, named.Error())
	}

	// Step 2 (Unknown path): delegate to handleGenericErrors. A non-nil
	// return means it recognised a connection pattern and logged via
	// FormatProduction; a nil return means it didn't recognise the
	// shape and the caller should fall back to the raw error.
	parsed := geh.handleGenericErrors(ctx, nodeError)

	// Step 3 (Unknown path): emit telemetry once. If handleGenericErrors
	// logged, we take the metric-only path to preserve the single-log
	// invariant; otherwise we emit our structured log as the sole entry.
	emitClassificationTelemetry(named, classified, chainID, origin, errorCode, errorMessage, parsed != nil)
	return parsed
}

// nodeErrorHandler classifies a node's error by the transport its proxy speaks: REST and
// GraphQL classify as REST, JSON-RPC and Tendermint as JSON-RPC, gRPC as gRPC. apiInterface is
// the proxy's own interface, which the error counter records: the transport is not one-to-one
// with it (MAG-5598).
type nodeErrorHandler struct {
	genericErrorHandler
	transport    common.TransportType
	chainFamily  common.ChainFamily
	chainID      string
	apiInterface string
}

func newNodeErrorHandler(transport common.TransportType, chainID string, apiInterface string) *nodeErrorHandler {
	return &nodeErrorHandler{transport: transport, chainFamily: common.GetChainFamilyOrDefault(chainID), chainID: chainID, apiInterface: apiInterface}
}

// forNode is the handler naming the node at nodeURL, of the provider name, in the errors it logs
// and returns (genericErrorHandler.named).
func (neh *nodeErrorHandler) forNode(name, nodeURL string) *nodeErrorHandler {
	neh.nodeName, neh.nodeURL = name, nodeURL
	return neh
}

func (neh *nodeErrorHandler) HandleNodeError(ctx context.Context, nodeError error) error {
	return handleAndClassify(ctx, nodeError, neh.transport, neh.chainFamily, neh.chainID, neh.apiInterface, &neh.genericErrorHandler)
}

type ErrorHandler interface {
	HandleNodeError(context.Context, error) error
	HandleStatusError(int, bool) error
	HandleJSONFormatError([]byte) error
	ValidateRequestAndResponseIds(json.RawMessage, json.RawMessage) error
}
