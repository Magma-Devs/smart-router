package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/goccy/go-json"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/compress"
	"github.com/gofiber/fiber/v2/middleware/favicon"
	"github.com/gofiber/websocket/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	common "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc/metadata"
)

const (
	// CustomerIDHeader is the wire-level key the router reads to count a
	// relay under the caller's customer (MAG-4727; project-id before it).
	// Used as the HTTP header name, the gRPC metadata key (lower-cased per
	// gRPC convention), and the fiber Locals key passing the value from the
	// HTTP upgrade context to the websocket handler.
	CustomerIDHeader           = "customer-id"
	RetryListeningInterval     = 10 // seconds
	relayMsgLogMaxChars        = 200
	RPCProviderNodeAddressHash = "Router-Provider-Node-Address-Hash"
	RPCProviderNodeExtension   = "Router-Provider-Node-Extension"
	WebSocketExtension         = "websocket"
)

var (
	MaxBatchRequestSize         = 0 // configured via --max-batch-request-size flag, 0 means unlimited
	ErrBatchRequestSizeExceeded = errors.New("batch request size exceeded the configured limit")
)

type RelayReplyWrapper struct {
	StatusCode int
	RelayReply *pairingtypes.RelayReply
}

type VerificationKey struct {
	Extension string
	Addon     string
}

type VerificationContainer struct {
	InternalPath   string
	ConnectionType string
	Name           string
	ParseDirective spectypes.ParseDirective
	Value          string
	LatestDistance uint64
	Severity       spectypes.ParseValue_VerificationSeverity
	VerificationKey
}

func (vc *VerificationContainer) IsActive() bool {
	if vc.Value == "" && vc.LatestDistance == 0 {
		return false
	}
	return true
}

type TaggedContainer struct {
	Parsing       *spectypes.ParseDirective
	ApiCollection *spectypes.ApiCollection
}

type ApiContainer struct {
	api           *spectypes.Api
	collectionKey CollectionKey
	// restMatcher is set for REST apis only, where ApiKey.Name is a pattern that has to be
	// matched rather than looked up. Compiled once at spec load; nil on every other interface.
	restMatcher *restApiMatcher
}

type ApiKey struct {
	Name           string
	ConnectionType string
	InternalPath   string
}

type CollectionKey struct {
	ConnectionType string
	InternalPath   string
	Addon          string
}

type BaseChainProxy struct {
	ErrorHandler
	averageBlockTime time.Duration
	NodeUrl          common.NodeUrl
	ChainID          string
	HashedNodeUrl    string
}

// nodeError is err with the proxy's node named as its error handler names it (nodeErrorHandler's
// forNode), or by its url's fingerprint (metrics.NodeError).
func (bcp *BaseChainProxy) nodeError(err error) error {
	if handler, ok := bcp.ErrorHandler.(*nodeErrorHandler); ok && handler.nodeURL != "" {
		return handler.named(err)
	}
	return metrics.NodeError(err, "", bcp.NodeUrl.Url)
}

// traceAttrs are the GUID, request, task and transaction ids a log line reads from ctx, followed
// by the line's own attributes.
func traceAttrs(ctx context.Context, attrs ...utils.Attribute) []utils.Attribute {
	return append([]utils.Attribute{
		{Key: "GUID", Value: ctx},
		{Key: utils.KEY_REQUEST_ID, Value: ctx},
		{Key: utils.KEY_TASK_ID, Value: ctx},
		{Key: utils.KEY_TRANSACTION_ID, Value: ctx},
	}, attrs...)
}

// requireNodeUrl refuses a provider endpoint configured with no node url; every chain proxy
// talks to its endpoint's first one.
func requireNodeUrl(rpcProviderEndpoint routersession.RPCProviderEndpoint) error {
	if len(rpcProviderEndpoint.NodeUrls) == 0 {
		return utils.FormatError("rpcProviderEndpoint.NodeUrl list is empty missing node url", nil, utils.Attribute{Key: "chainID", Value: rpcProviderEndpoint.ChainID}, utils.Attribute{Key: "ApiInterface", Value: rpcProviderEndpoint.ApiInterface})
	}
	return nil
}

// returns the node url and chain id for that proxy.
func (bcp *BaseChainProxy) GetChainProxyInformation() (common.NodeUrl, string) {
	return bcp.NodeUrl, bcp.ChainID
}

func (bcp *BaseChainProxy) CapTimeoutForSend(ctx context.Context, chainMessage ChainMessageForSend) (context.Context, context.CancelFunc) {
	relayTimeout := GetRelayTimeout(chainMessage, bcp.averageBlockTime)
	processingTimeout := common.GetTimeoutForProcessing(relayTimeout, GetTimeoutInfo(chainMessage))
	connectCtx, cancel := bcp.NodeUrl.LowerContextTimeout(ctx, processingTimeout)
	return connectCtx, cancel
}

// relayBodyForLog is the form of a client's request body that the listeners' log lines carry: its
// head and tail, relayMsgLogMaxChars bytes in all, cut on rune boundaries. A body holds what the
// client sends, signed transactions included. The request line (debug) and the failure line (error)
// carry it, so the whole body is logged only when --debug-relays asks for it.
//
// A body the cut shortens is redacted before it is cut, as parser.CapStringLen's field is, so no part
// of a secret survives the cut. utils.FormatLongStringRedacted redacts only a bounded way past the
// parts the cut keeps, so a body's size does not set what the line costs.
func relayBodyForLog(body string, debugRelays bool) string {
	if debugRelays {
		return body
	}
	return utils.FormatLongStringRedacted(body, relayMsgLogMaxChars)
}

func extractDappIDFromFiberContext(c *fiber.Ctx) (dappID string) {
	// fiber.Ctx.Get returns a string aliased to fasthttp's per-request
	// header buffer (zero-copy via unsafe). The buffer is recycled when
	// the request completes and reused for subsequent requests on the
	// same worker. RelayMetrics.ProjectHash is enqueued asynchronously
	// into the OTel BatchLogProcessor and serialized after the request
	// returns — by then the backing array may already hold another
	// request's headers, prefix-overwriting the customer id. Clone to
	// detach from fasthttp's pool.
	dappID = strings.Clone(c.Get(CustomerIDHeader))
	if dappID == "" {
		dappID = generateNewDappID()
	}
	return dappID
}

// extractDappIDFromGrpcHeader extracts the customer id from gRPC metadata.
func extractDappIDFromGrpcHeader(metadataValues metadata.MD) string {
	dappId := generateNewDappID()
	if values, ok := metadataValues[CustomerIDHeader]; ok && len(values) > 0 {
		// Not the HTTP path's hazard: grpc-go decodes every metadata value into
		// its own string (x/net's hpack decoder allocates, and a -bin value is
		// base64-decoded into a fresh one), so incoming metadata never points
		// into the transport's receive buffer. The clone is kept as a cheap
		// guard against a transport that does not make that promise; nothing
		// depends on it (MAG-3881).
		dappId = strings.Clone(values[0])
	}
	return dappId
}

// generateNewDappID generates default dappID
// In future we can also implement unique dappID generation
func generateNewDappID() string {
	return "DefaultDappID"
}

func constructFiberCallbackWithHeaderAndParameterExtraction(callbackToBeCalled fiber.Handler) fiber.Handler {
	webSocketCallback := callbackToBeCalled
	handler := func(c *fiber.Ctx) error {
		// Extract the customer id from headers and stash it in the request-scoped
		// fiber context for the websocket handler to read after the upgrade.
		dappID := extractDappIDFromFiberContext(c)
		c.Locals(CustomerIDHeader, dappID)
		return webSocketCallback(c) // uses external dappID
	}
	return handler
}

// drainHTTPThenWS performs the graceful shutdown sequence shared by every
// chain listener that serves websockets: close the serve gate, which drains
// in-flight HTTP, then wait for the per-listener websocket WaitGroup to reach
// zero. The HTTP shutdown runs first so that (a) the listener stops accepting
// new /ws upgrades and (b) any in-flight upgrade handler — which performs
// wsWG.Add(1) synchronously in the upgrade middleware — has been observed
// before wsWG.Wait runs. If the caller's context expires before wsWG drains,
// we log a warning and return; the listener is already closed and remaining WS
// conns will tear down when the process exits. name is used to disambiguate
// the warning across listeners.
func drainHTTPThenWS(ctx context.Context, gate *serveGate, wg *sync.WaitGroup, name string) error {
	httpErr := gate.close(ctx)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		utils.FormatWarning(name+": WS goroutines did not finish within shutdown grace period", nil)
	}
	return httpErr
}

// isUTXOFamily reports whether chainID's reply bodies need the JSON-RPC 1.0 fixup below.
// Membership is not a judgement call: it is exactly "the chain's spec is BTC or imports it",
// which is what makes the node a Bitcoin Core derivative speaking JSON-RPC 1.0, and it is what
// puts a chain in the Bitcoin family: the router gives a spec its family from its imports when it
// loads the catalog (common.RegisterChainFamilies). A new BTC-derived spec takes this path with no
// list to update.
//
// A hand-kept list did not: MAG-3077 found BTCT4, BTCS, DASH, DASHT, ZCASH and ZCASHT missing, and
// PEP, PEPT, QTUM and QTUMT were missing again (MAG-5246). Those chains took the non-UTXO path and
// returned bodies with "jsonrpc":"2.0" injected and a null "error" stripped. That is precisely the
// mangling checkUTXOResponseAndFixReply exists to undo, and it breaks Bitcoin-derived clients that
// read resp["error"] unconditionally.
//
// MONERO/MONEROT are deliberately not Bitcoin: monero.json declares no imports and monerod speaks
// JSON-RPC 2.0, so it needs no 1.0 fixup. Lookup is case-sensitive because spec indexes are
// upper-case by construction.
func isUTXOFamily(chainID string) bool {
	family, ok := common.GetChainFamily(chainID)
	return ok && family == common.ChainFamilyBitcoin
}

// checkUTXOResponseAndFixReply returns the reply body for UTXO-family chains after
// reformatting it for JSON-RPC 1.0 semantics, and returns replyData unchanged for all
// other chains. The non-UTXO path is zero-copy: hot chains (ETH, Cosmos, etc.) no
// longer pay a full string(replyData) allocation per response.
func checkUTXOResponseAndFixReply(chainID string, replyData []byte) []byte {
	if !isUTXOFamily(chainID) {
		return replyData
	}

	// Try single response first
	var jsonMsg *rpcclient.JsonrpcMessage
	if err := json.Unmarshal(replyData, &jsonMsg); err == nil {
		// MAG-3077: err == nil does NOT imply jsonMsg != nil. The target is a *pointer*,
		// and JSON `null` is a legal value for one, so a reply body of `null` unmarshals
		// as (nil pointer, nil error) — the one input that reaches here non-convertible.
		// Every other scalar body (`5`, `true`, `"s"`) fails to unmarshal into the struct
		// and takes the batch path below instead. Dereferencing the nil in
		// convertToUTXOResponse panicked, and with no recover middleware on the fiber
		// request path that ended the process for every in-flight caller, not just this
		// relay. Hand the node's bytes back unchanged, as this function already does for
		// every other body it cannot convert.
		if jsonMsg == nil {
			return replyData
		}
		if marshaledRes, err := json.Marshal(convertToUTXOResponse(jsonMsg)); err == nil {
			return marshaledRes
		}
		return replyData
	}

	// Try batch response (JSON array)
	var jsonMsgs []rpcclient.JsonrpcMessage
	if err := json.Unmarshal(replyData, &jsonMsgs); err == nil && len(jsonMsgs) > 0 {
		btcBatch := make([]*rpcclient.BTCResponse, len(jsonMsgs))
		for i := range jsonMsgs {
			btcBatch[i] = convertToUTXOResponse(&jsonMsgs[i])
		}
		if marshaledRes, err := json.Marshal(btcBatch); err == nil {
			return marshaledRes
		}
	}

	// Reached only if batch unmarshal failed OR batch marshal failed: return the
	// original bytes unchanged so the caller still gets a well-formed reply.
	return replyData
}

// convertToUTXOResponse converts a JsonrpcMessage to BTCResponse format.
// UTXO-family chains use JSON-RPC 1.0 which omits the "jsonrpc" field and always
// includes the "error" field (even when null). The relay pipeline may add "jsonrpc":"2.0"
// and strip null errors during response reconstruction — this undoes those changes.
func convertToUTXOResponse(msg *rpcclient.JsonrpcMessage) *rpcclient.BTCResponse {
	if msg == nil {
		// Unreachable from both current call sites: the single-response path filters nil
		// above, and the batch path passes &jsonMsgs[i], which is never nil. Kept so the
		// helper is total on its own signature rather than relying on a caller invariant —
		// the caller-side guard is the real fix, this only bounds a future third caller to
		// an empty response instead of a process exit.
		return &rpcclient.BTCResponse{}
	}
	return &rpcclient.BTCResponse{
		// Omit Version: UTXO-family nodes use JSON-RPC 1.0 which doesn't include the "jsonrpc" field.
		// The relay pipeline may inject "2.0" during reconstruction; leaving Version empty strips it
		// (BTCResponse.Version has omitempty).
		ID:     msg.ID,
		Method: msg.Method,
		Error:  msg.Error,
		Result: msg.Result,
	}
}

// addHeadersAndSendBytes writes response metadata headers and sends the raw body via
// fiber.Ctx.Send to avoid the []byte → string → []byte round-trip that fiber.Ctx.SendString
// imposes at every call site. Hot-path response bodies (already []byte from the relay
// pipeline) no longer pay an extra string-conversion allocation per request.
func addHeadersAndSendBytes(c *fiber.Ctx, metaData []pairingtypes.Metadata, data []byte) error {
	for _, value := range metaData {
		c.Set(value.Name, value.Value)
	}

	return c.Send(data)
}

// convertToJsonError returns a JSON-encoded `{"error": errorMsg}` body as raw bytes.
// Returning []byte (rather than string) lets every error-path caller hand the
// result straight to addHeadersAndSendBytes / fiber.Ctx.Send with no conversion.
//
// NOTE: This helper produces a non-spec error envelope (`error` is a string).
// It is retained for non-JSON-RPC chain interfaces (REST, Tendermint GET) whose
// clients do not expect JSON-RPC 2.0 §5.1 shape. For JSON-RPC interfaces use
// convertToJsonRpcError below.
func convertToJsonError(errorMsg string) []byte {
	jsonResponse, err := json.Marshal(fiber.Map{
		"error": errorMsg,
	})
	if err != nil {
		return []byte(`{"error": "Failed to marshal error response to json"}`)
	}

	return jsonResponse
}

// graphQLRefusalStatus is the HTTP status the GraphQL listener answers a request it refuses with:
// one past the router's own limits (MAG-4577), one the router and the node would read differently
// (MAG-4908), and one the router cannot read (MAG-4351, whose owner decided 400 on 2026-11-09; the
// GraphQL-over-HTTP draft answers a parse failure with 400 too).
//
// 400, for three reasons. The request itself is the reason and no retry of it can succeed, which is
// the 4xx half of the status line and the whole point of the change: a 500 told every alert rule and
// retry policy between the caller and the router that the router had failed, for a request the
// router had read and declined. It is the status this router already answers its other
// "the request itself is the reason" refusal with (a JSON-RPC batch the chain cannot take,
// jsonRPC.go). And it claims nothing the router has not checked, where 422 asserts the syntax is
// correct — which the depth limit refuses before the parser can say — and 413 speaks of content
// length, which is not what these limits measure: a query with 301 root fields can be a few hundred
// bytes.
//
// ONE constant for every refusal, so the owner's answer is one edit. The router owner was asked to
// confirm 400 against 413 and 422 on MAG-4577; the ticket records the choice as theirs.
const graphQLRefusalStatus = fiber.StatusBadRequest

// convertToGraphQLError returns a GraphQL response carrying one error, which is what a GraphQL
// client reads: a JSON object with an `errors` list whose entries have a `message` (GraphQL
// specification, Response Format).
//
// It has no `data` key. A refusal is a request error: the router declines before anything runs,
// and for an error raised before execution begins the specification leaves `data` out. A `data`
// entry, even `null`, tells the client the operation ran, which the 4xx status contradicts
// (MAG-4577).
//
// The router's generic error body (convertToJsonError above) is `{"error": "<json text>"}` — a JSON
// document inside a JSON string, with no errors list at all. A standard GraphQL client looks for
// the list, finds none, and reports a transport failure instead of the reason; a person has to read
// a string to find it (MAG-4577).
//
// guid goes in `extensions`, which the specification reserves for exactly this. It is the id the
// router's own log line carries, so support can still join a complaint to the request, which the
// old body gave up only because it was unreadable.
//
// code goes in `extensions` too, where GraphQL servers put an error's code: GRAPHQL_PARSE_FAILED
// for a query that does not parse, REQUEST_REFUSED for any other request the router cannot read
// (MAG-4351). Empty leaves it out, which is the limits' and MAG-4908's reply as decided (MAG-4577).
// The router's own error field (`router_error` in the rulebook) is not written yet: its name waits
// on one naming decision for every interface, and GraphQL follows it in MAG-4911.
func convertToGraphQLError(message, code, guid string) []byte {
	extensions := map[string]string{}
	if code != "" {
		extensions["code"] = code
	}
	if guid != "" {
		extensions["guid"] = guid
	}
	return graphQLErrorDocument(message, extensions)
}

// ConvertToGraphQLWriteOutcomeError returns the router's own GraphQL error document for a write
// whose outcome it answers as unknown (MAG-5122): the same shape convertToGraphQLError uses — no
// `data` key (subtask 1's router reply shape) — with write_outcome, and tx_hash when the digest is
// known, added to `extensions` beside guid. A client reads the verdict from the field GraphQL
// reserves for structured error metadata rather than parsing the message text.
//
// Exported: the GraphQL wire shape belongs to this package, and rpcsmartrouter builds this body
// for the one write-outcome case it answers with a client-error-free status (MAG-5122).
func ConvertToGraphQLWriteOutcomeError(message, guid, writeOutcome, txHash string) []byte {
	extensions := map[string]string{"write_outcome": writeOutcome}
	if guid != "" {
		extensions["guid"] = guid
	}
	if txHash != "" {
		extensions["tx_hash"] = txHash
	}
	return graphQLErrorDocument(message, extensions)
}

// ConvertToGraphQLNotSentWriteError is the router's GraphQL error document for a write no copy of
// which left it (MAG-5122 T16): the reply to a request no provider answered, with its code
// NO_PROVIDER_ANSWER and the guid (MAG-5119), and write_outcome: not_sent, and tx_hash when the
// digest is known, beside them.
func ConvertToGraphQLNotSentWriteError(message, guid, txHash string) []byte {
	extensions := map[string]string{"code": graphQLNoProviderAnswerCode, "write_outcome": "not_sent"}
	if guid != "" {
		extensions["guid"] = guid
	}
	if txHash != "" {
		extensions["tx_hash"] = txHash
	}
	return graphQLErrorDocument(message, extensions)
}

// graphQLErrorDocument is the one-error GraphQL response body convertToGraphQLError and
// ConvertToGraphQLWriteOutcomeError share: no `data` key, one entry in `errors`, extensions
// omitted when empty.
func graphQLErrorDocument(message string, extensions map[string]string) []byte {
	type graphQLErrorEntry struct {
		Message    string            `json:"message"`
		Extensions map[string]string `json:"extensions,omitempty"`
	}
	entry := graphQLErrorEntry{Message: message}
	if len(extensions) > 0 {
		entry.Extensions = extensions
	}
	body := struct {
		Errors []graphQLErrorEntry `json:"errors"`
	}{
		Errors: []graphQLErrorEntry{entry},
	}
	jsonResponse, err := json.Marshal(body)
	if err != nil {
		// Unreachable: every field is a string. Still a GraphQL error document, so a client
		// that reaches it reads it the same way.
		return []byte(`{"errors":[{"message":"failed to marshal error response to json"}]}`)
	}
	return jsonResponse
}

// convertToJsonRpcError returns a JSON-RPC 2.0 §5.1 compliant error envelope:
//
//	{"jsonrpc":"2.0", "id": <reqID>, "error": {"code": -32000, "message": "...", "data": {...}}}
//
// Spec-compliant clients (Web3.py, ethers.js, viem) require `error` to be an
// Object with `code` (int) and `message` (string). Previously the JSON-RPC
// error path used convertToJsonError, which set `error` to a stringified
// envelope — clients crashed reading response.error.code on a string.
//
// rawErrorMsg: the JSON string previously produced by GetUniqueGuidResponseForError
// (shape: {"Error_GUID":"<guid>","Error":"<inner message>"}). We parse it to
// extract the GUID and the inner error message; the inner message becomes the
// JSON-RPC `message`, and full context lands under `data` for debugging.
//
// requestBody: the raw incoming JSON-RPC request body. We extract `id` from it
// so the response preserves request correlation. If parsing fails, id is null
// (still spec-valid).
//
// Code -32000 is from JSON-RPC 2.0 §5.1 implementation-defined server-error
// range (-32000 to -32099). It is the appropriate code for router-synthesized
// errors that are not parse/method/invalid-params/internal — e.g. "Selected
// provider not available", retry exhaustion, consistency pre-validation, etc.
func convertToJsonRpcError(rawErrorMsg string, requestBody []byte) []byte {
	// Extract id from the original request so the client can correlate.
	// Fall back to JSON null if the body is malformed or id is absent —
	// spec-compliant for notifications and unparseable requests.
	var reqID json.RawMessage
	if len(requestBody) > 0 {
		var probe struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(requestBody, &probe); err == nil && len(probe.ID) > 0 {
			reqID = probe.ID
		}
	}
	if len(reqID) == 0 {
		reqID = json.RawMessage("null")
	}

	// Parse the stringified envelope produced by GetUniqueGuidResponseForError.
	// Shape: {"Error_GUID":"<guid>","Error":"<inner-error-message>"}.
	// Fall back to the raw string if parsing fails — we still produce a valid
	// JSON-RPC error envelope.
	var parsed struct {
		ErrorGUID string `json:"Error_GUID"`
		Error     string `json:"Error"`
	}
	guid := ""
	message := rawErrorMsg
	if err := json.Unmarshal([]byte(rawErrorMsg), &parsed); err == nil {
		guid = parsed.ErrorGUID
		if parsed.Error != "" {
			message = parsed.Error
		} else if guid != "" {
			// GetUniqueGuidResponseForError elides the Error field via ,omitempty
			// when ReturnMaskedErrors == "true". In that mode rawErrorMsg is just
			// `{"Error_GUID":"<guid>"}` — surfacing it as the JSON-RPC message
			// would leak a raw JSON envelope into error.message, which is the
			// exact failure shape this helper was added to avoid.
			message = "Internal server error"
		}
	}
	if message == "" {
		message = "Internal server error"
	}

	data := map[string]any{}
	if guid != "" {
		data["guid"] = guid
	}
	// The inner error message from FormatError already embeds provider
	// context (selectedProvider, validProviders, addon, extensions, GUID) in
	// its appended attribute block. Surface it under data.error so the full
	// context is preserved for debugging without brittle substring parsing.
	data["error"] = message

	envelope := fiber.Map{
		"jsonrpc": "2.0",
		"id":      reqID,
		"error": fiber.Map{
			"code":    -32000,
			"message": message,
			"data":    data,
		},
	}

	jsonResponse, err := json.Marshal(envelope)
	if err != nil {
		// Last-resort fallback — still spec-compliant.
		return []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Failed to marshal error response"}}`)
	}
	return jsonResponse
}

func addAttributeToError(key, value, errorMessage string) string {
	return errorMessage + fmt.Sprintf(`, "%v": "%v"`, key, value)
}

func validateEndpoints(endpoints []common.NodeUrl, apiInterface string) {
	for _, endpoint := range endpoints {
		common.ValidateEndpoint(endpoint.Url, apiInterface)
	}
}

// listenWithRetry binds address and serves app on it, binding again after a failure, until
// ctx ends or gate is closed. A socket bound after the gate closed is closed unserved.
func listenWithRetry(ctx context.Context, app *fiber.App, address string, chosenAddrCh *common.SafeChannelSender[string], gate *serveGate) {
	for {
		ln, err := net.Listen("tcp", address)
		if err != nil {
			utils.FormatError("net.Listen(tcp, address)", err, utils.LogAttr("address", address))
		} else {
			if !gate.open(app, ln) {
				return
			}
			chosenAddrCh.Send(ln.Addr().String())

			err = app.Listener(ln)
			if err != nil {
				utils.FormatError("app.Listen(listenAddr)", err)
			}
		}

		// Stop retrying on shutdown. Without this, after app.Listener returns the
		// loop would sleep and rebind the port, undoing the shutdown.
		if gate.isClosed() {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(RetryListeningInterval * time.Second):
		}
	}
}

func GetListenerWithRetryGrpc(protocol, addr string) net.Listener {
	for {
		lis, err := net.Listen(protocol, addr)
		if err == nil {
			return lis
		}
		utils.FormatError("failure setting up listener, net.Listen(protocol, addr)", err, utils.Attribute{Key: "listenAddr", Value: addr})
		time.Sleep(RetryListeningInterval * time.Second)
		utils.FormatWarning("Attempting connection retry", nil)
	}
}

// detachedReqHeaders returns the request's headers with every name and value copied out of
// fasthttp's per-request buffers. fiber's GetReqHeaders hands them back zero-copy (no Immutable
// config), and fasthttp reuses a header slot's buffer for the next request on the connection, so a
// header string kept past the handler changes under whoever kept it: a pinned provider name held as
// a metric label, a request id read by a goroutine after the reply, an Origin serialized by the usage
// sink (MAG-3881). Every consumer of the map below this point gets owned strings. It builds the map
// the way GetReqHeaders does, copying each string as it goes, rather than copying GetReqHeaders'
// map, which would build it twice.
//
// That covers the tracing ids utils.ExtractWantedHeadersFromCachedMap stamps from this map on the
// request's context, which outlives the handler.
func detachedReqHeaders(c *fiber.Ctx) map[string][]string {
	headers := make(map[string][]string)
	c.Request().Header.VisitAll(func(name, value []byte) {
		key := string(name)
		headers[key] = append(headers[key], string(value))
	})
	return headers
}

// GetHeaderFromCachedMap extracts a header value from a cached headers map.
// Returns the first value if present, or the defaultValue if not found.
// This avoids repeated calls to fiberCtx.Get() which has overhead.
// The value is returned as stored, so a caller that keeps it needs a map of owned strings,
// which is what the listeners pass (detachedReqHeaders).
func GetHeaderFromCachedMap(headers map[string][]string, key string, defaultValue string) string {
	if values, ok := headers[key]; ok && len(values) > 0 {
		return values[0]
	}
	return defaultValue
}

// convertToMetadataMap flattens HTTP request headers, joining a repeated header's values with
// ", ". The HTTP listeners use it for the client headers they relay.
func convertToMetadataMap(md map[string][]string) []pairingtypes.Metadata {
	metadata := make([]pairingtypes.Metadata, len(md))
	indexer := 0
	for k, v := range md {
		metadata[indexer] = pairingtypes.Metadata{Name: k, Value: strings.Join(v, ", ")}
		indexer += 1
	}
	return metadata
}

// convertToMetadataMapOfSlices keeps only the first value of each key. It carries node reply
// headers (REST, GraphQL) and gRPC metadata, both ways.
func convertToMetadataMapOfSlices(md map[string][]string) []pairingtypes.Metadata {
	metadata := make([]pairingtypes.Metadata, len(md))
	indexer := 0
	for k, v := range md {
		metadata[indexer] = pairingtypes.Metadata{Name: k, Value: v[0]}
		indexer += 1
	}
	return metadata
}

// GRPCReplyMetadata is md as the gRPC listener sends a node's reply metadata to the client: each
// value made sendable (sendableGrpcValue). A stream's ending trailers go out through it too, so a
// node's trailer reads the same on a stream as on a single-reply call (MAG-5853).
func GRPCReplyMetadata(md []pairingtypes.Metadata) metadata.MD {
	return convertRelayMetaDataToMDMetaData(md)
}

func convertRelayMetaDataToMDMetaData(md []pairingtypes.Metadata) metadata.MD {
	responseMetaData := make(metadata.MD)
	for _, v := range md {
		responseMetaData[v.Name] = append(responseMetaData[v.Name], sendableGrpcValue(v.Name, v.Value))
	}
	return responseMetaData
}

// sendableGrpcValue percent-encodes the bytes gRPC refuses in a non-binary header value
// (anything outside printable ASCII, and the % that escapes them). gRPC drops every reply
// header when one value has such a byte, so one value must not cost the rest.
func sendableGrpcValue(name, value string) string {
	if strings.HasSuffix(strings.ToLower(name), "-bin") {
		return value
	}
	for i := 0; i < len(value); i++ {
		if c := value[i]; c < 0x20 || c > 0x7e {
			var b strings.Builder
			for j := 0; j < len(value); j++ {
				if c := value[j]; c < 0x20 || c > 0x7e || c == '%' {
					fmt.Fprintf(&b, "%%%02X", c)
				} else {
					b.WriteByte(c)
				}
			}
			return b.String()
		}
	}
	return value
}

// split two requested blocks to the most advanced and most behind
// the hierarchy is as follows:
// NOT_APPLICABLE
// LATEST_BLOCK
// PENDING_BLOCK
// SAFE
// FINALIZED
// numeric value (descending)
// EARLIEST
func CompareRequestedBlockInBatch(currentLatestRequestedBlock, currentEarliestRequestedBlock, parsedBlock int64) (latestCombinedBlock int64, earliestCombinedBlock int64) {
	latestCallback := func(currentLatest int64, parsedBlock int64) int64 {
		if currentLatest < 0 && parsedBlock < 0 {
			return max(currentLatest, parsedBlock)
		}

		// Block 0 is a numeric block like any other on this side: a "latest"-style sentinel is
		// newer than it, so a batch mixing "latest" with block 0 asks about "latest", not about
		// block 0 (which the cache would file as finalized).
		if currentLatest >= 0 && parsedBlock < 0 && parsedBlock != spectypes.EARLIEST_BLOCK {
			return parsedBlock
		}

		if currentLatest < 0 && parsedBlock >= 0 && currentLatest != spectypes.EARLIEST_BLOCK {
			return currentLatest
		}

		return max(currentLatest, parsedBlock)
	}

	return latestCallback(currentLatestRequestedBlock, parsedBlock), CombineEarliestRequestedBlock(currentEarliestRequestedBlock, parsedBlock)
}

// CombineEarliestRequestedBlock folds parsedBlock into the earliest block a request asks for, be
// it a batch element or the lower bound of a range: the chain's first block wins over anything, an
// element nobody could parse makes the whole request unjudgeable, a concrete block wins over a
// "latest"-style sentinel, and between two concrete blocks the lower one wins.
func CombineEarliestRequestedBlock(currentEarliest, parsedBlock int64) int64 {
	if currentEarliest == spectypes.EARLIEST_BLOCK || parsedBlock == spectypes.EARLIEST_BLOCK {
		return spectypes.EARLIEST_BLOCK
	}

	if currentEarliest == spectypes.NOT_APPLICABLE || parsedBlock == spectypes.NOT_APPLICABLE {
		return spectypes.NOT_APPLICABLE
	}

	if currentEarliest < 0 && parsedBlock < 0 {
		return min(currentEarliest, parsedBlock)
	}

	if currentEarliest > 0 && parsedBlock < 0 {
		return currentEarliest
	}

	if currentEarliest < 0 && parsedBlock > 0 {
		return parsedBlock
	}

	return min(currentEarliest, parsedBlock)
}

// GetRelayTimeout returns the per-attempt WINDOW: how long an endpoint is expected to take, and so
// the interval after which the state machine dispatches another one.
//
// It is NOT how long an attempt may live — that is the processing budget, or for a copy of a
// write its own budget (common.WriteCopyBudget); see sendRelayToDirectEndpoints.
//
// A caller's router-relay-timeout replaces the computed window only once it has been bounded
// (common.BoundCallerRelayTimeout), and a bounded value is always positive. The window feeds
// time.NewTicker, and the processing budget is never shorter than it, so this is the one place both
// hazards of an unchecked header are closed for every consumer of the window (MAG-3600).
//
// A write ignores router-relay-timeout (MAG-5232, Part I): its window is always its own. A shorter
// value can only cut off a copy that may already have broadcast, which turns a write that landed into
// an unknown outcome, and a longer one would hold the request past the write's own budget.
func GetRelayTimeout(chainMessage ChainMessageForSend, averageBlockTime time.Duration) time.Duration {
	ownWindow := routerRelayTimeout(chainMessage, averageBlockTime)
	if GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return ownWindow
	}
	if override := chainMessage.TimeoutOverride(); override != 0 {
		if window, ok := common.BoundCallerRelayTimeout(override, ownWindow, GetTimeoutInfo(chainMessage)); ok {
			return window
		}
	}
	return ownWindow
}

// routerRelayTimeout is the window the router computes for a message by itself: the spec's
// timeout_ms, or its compute units at --min-relay-timeout at least, plus twice the block time for a
// hanging call.
func routerRelayTimeout(chainMessage ChainMessageForSend, averageBlockTime time.Duration) time.Duration {
	extraRelayTimeout := time.Duration(0)
	if IsHangingApi(chainMessage) {
		extraRelayTimeout = averageBlockTime * 2
	}
	relayTimeAddition := common.GetTimePerCu(GetComputeUnits(chainMessage))
	if chainMessage.GetApi().TimeoutMs > 0 {
		relayTimeAddition = time.Millisecond * time.Duration(chainMessage.GetApi().TimeoutMs)
	}
	return extraRelayTimeout + relayTimeAddition
}

// applyResponseCompression wires the fiber compress middleware according to
// cmdFlags.ResponseCompression. Modes:
//
//	"off"    — no compression middleware registered. Cheapest on CPU; clients get
//	           raw bytes. Use when the process sits behind a compressing ingress.
//	"brotli" — current legacy behavior: fasthttp auto-negotiates br/gzip/deflate
//	           based on Accept-Encoding. Brotli in Go costs ~3x the CPU of gzip
//	           for similar wire savings, so this is the expensive choice.
//	"gzip"   — default. Strips `br` from Accept-Encoding before fasthttp's
//	           encoder picks, so the best encoding advertised falls back to gzip
//	           (or deflate). ~3x cheaper than brotli on the same workload.
//
// Any unknown value is treated as "gzip" but logs a warning — a deploy-time
// typo in the flag would otherwise silently downgrade compression config.
func applyResponseCompression(app *fiber.App, mode string) {
	normalized := strings.ToLower(strings.TrimSpace(mode))
	switch normalized {
	case common.ResponseCompressionOff:
		return
	case common.ResponseCompressionBrotli:
		app.Use(compress.New(compress.Config{Level: compress.LevelBestSpeed}))
	default: // "gzip", "", or anything else
		if normalized != common.ResponseCompressionGzip && normalized != "" {
			utils.FormatWarning("unknown response-compression mode, falling back to gzip",
				nil, utils.LogAttr("mode", mode))
		}
		app.Use(stripBrotliAcceptEncoding)
		app.Use(compress.New(compress.Config{Level: compress.LevelBestSpeed}))
	}
}

// stripBrotliAcceptEncoding removes the `br` coding from Accept-Encoding before
// downstream middleware inspects it. Preserves q-values on remaining codings and
// is a no-op when the header is missing. Case-insensitive per RFC 7231 §5.3.4.
func stripBrotliAcceptEncoding(c *fiber.Ctx) error {
	ae := c.Get(fiber.HeaderAcceptEncoding)
	if ae == "" {
		return c.Next()
	}
	parts := strings.Split(ae, ",")
	kept := parts[:0]
	stripped := false
	for _, part := range parts {
		coding := part
		if semi := strings.IndexByte(coding, ';'); semi >= 0 {
			coding = coding[:semi]
		}
		if strings.EqualFold(strings.TrimSpace(coding), "br") {
			stripped = true
			continue
		}
		kept = append(kept, part)
	}
	if stripped {
		if len(kept) == 0 {
			// Client advertised only `br`. An absent Accept-Encoding is
			// semantically different from an empty-value one: many stacks
			// (fasthttp included) treat absent as "no client preference, pick
			// your default" while empty-value can short-circuit content
			// negotiation entirely. Delete the header to fall back to default.
			c.Request().Header.Del(fiber.HeaderAcceptEncoding)
		} else {
			c.Request().Header.Set(fiber.HeaderAcceptEncoding, strings.Join(kept, ","))
		}
	}
	return c.Next()
}

// chainListenerBase holds what every chain listener is built with, and the address it
// listens on once Serve has bound it.
type chainListenerBase struct {
	endpoint         *routersession.RPCEndpoint
	relaySender      RelaySender
	healthReporter   HealthReporter
	logger           *metrics.RPCConsumerLogs
	listeningAddress atomic.Pointer[string]
	gate             serveGate
}

// serveGate orders a listener's Shutdown against its serve loop, whichever runs first.
// fasthttp's Shutdown closes only the listeners its Serve has already taken, and returns at
// once when there are none, so a Shutdown that ran before Serve took the socket left the server
// to serve it afterwards. Shutdown closes the gate instead: a socket bound but not yet served is
// closed under it, and one the loop binds afterwards is closed before Serve sees it.
type serveGate struct {
	mu     sync.Mutex
	closed bool
	app    *fiber.App
	ln     net.Listener
}

// open records app and the listener it is about to serve. Once the gate is closed it closes
// ln instead and reports false.
func (g *serveGate) open(app *fiber.App, ln net.Listener) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		_ = ln.Close()
		return false
	}
	g.app, g.ln = app, ln
	return true
}

func (g *serveGate) isClosed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// close shuts the gate, drains the in-flight requests of the app it let through, and closes
// that app's listener, which Serve may not have taken yet.
func (g *serveGate) close(ctx context.Context) error {
	g.mu.Lock()
	g.closed = true
	app, ln := g.app, g.ln
	g.mu.Unlock()
	if app == nil {
		return nil
	}
	err := app.ShutdownWithContext(ctx)
	// Already closed when Serve had taken it.
	_ = ln.Close()
	return err
}

func (apil *chainListenerBase) GetListeningAddress() string {
	if p := apil.listeningAddress.Load(); p != nil {
		return *p
	}
	return ""
}

// setup a common preflight and cors configuration allowing wild cards and preflight caching.
//
// servesWebSocketUpgrades says whether the caller registers a route that can serve a
// websocket upgrade. Only those listeners may hand an upgrade on the health path
// past the health handler; see the health route below for why the distinction has
// to be explicit rather than inferred.
// Every listener answers a DELETE itself (MAG-4524, MAG-5255): GraphQL refuses it with 405 and
// Allow: POST like every method it does not serve, JSON-RPC the same way it refuses a GET without an
// upgrade (405, Allow: POST), Tendermint RPC through fiber, as it refuses a PUT, and REST as any
// method the spec has no collection for (405 with the path's methods in Allow and REQUEST_REFUSED).
// The setup used to answer it with 204 before any route ran.
//
// options adjust the setup for one listener (listenerAppOption).
func createAndSetupBaseAppListener(cmdFlags common.ConsumerCmdFlags, healthCheckPath string, healthReporter HealthReporter, servesWebSocketUpgrades bool, options ...listenerAppOption) *fiber.App {
	config := fiber.Config{
		JSONEncoder: json.Marshal,
		JSONDecoder: json.Unmarshal,
		// Fiber's default is 4 KiB, which mTLS X-Forwarded-Client-Cert headers (PEM-encoded
		// certs, often with chains) routinely exceed — fasthttp then 431s before any handler runs.
		// 128 KiB matches the Envoy Gateway ClientTrafficPolicy ceiling in deployment.
		ReadBufferSize:  128 * 1024,
		WriteBufferSize: 128 * 1024,
	}
	faviconGetOnly := false
	for _, option := range options {
		if option.configure != nil {
			option.configure(&config)
		}
		faviconGetOnly = faviconGetOnly || option.faviconGetOnly
	}
	app := fiber.New(config)
	faviconConfig := favicon.ConfigDefault
	if faviconGetOnly {
		faviconConfig.Next = func(c *fiber.Ctx) bool {
			return c.Method() != fiber.MethodGet && c.Method() != fiber.MethodHead
		}
	}
	app.Use(favicon.New(faviconConfig))
	applyResponseCompression(app, cmdFlags.ResponseCompression)
	app.Use(func(c *fiber.Ctx) error {
		setCORSResponseHeaders(c, cmdFlags)
		// Handle preflight requests directly
		if c.Method() == "OPTIONS" {
			// set up all allowed methods.
			c.Set("Access-Control-Allow-Methods", cmdFlags.MethodsFlag)
			// allow headers — the cors-headers flag defaults to "", which would
			// echo an empty allow-list and make the browser reject any preflight
			// that carries a non-simple header (e.g. Content-Type: application/json).
			// Treat empty as "*" so the default posture matches the flag's help text
			// ("* for all") and the wild-card origin we already set above.
			allowHeaders := cmdFlags.HeadersFlag
			if allowHeaders == "" {
				allowHeaders = "*"
			}
			c.Set("Access-Control-Allow-Headers", allowHeaders)
			// allow credentials
			c.Set("Access-Control-Allow-Credentials", cmdFlags.CredentialsFlag)
			// Cache preflight request for 24 hours (in seconds)
			c.Set("Access-Control-Max-Age", cmdFlags.CDNCacheDuration)
			return c.SendStatus(fiber.StatusNoContent)
		}
		return c.Next()
	})

	app.Get(healthCheckPath, func(fiberCtx *fiber.Ctx) error {
		// A GET carrying the upgrade headers is a websocket client, whatever path it
		// guessed. Fiber matches routes in registration order and this one is
		// registered before the listeners' upgrade catch-all, so with
		// health-check-path set to "/" a client dialling the bare endpoint URL was
		// answered with a health body instead of an upgrade. Hand it on.
		//
		// Only where there is something to hand it to. Next() means "whatever route
		// is registered after this one", which is the upgrade catch-all on the
		// jsonrpc and tendermint listeners but the relay handler on rest, which
		// registers no GET route at all — handing on there turned a health probe
		// into a chain request. The caller states which it is, so a new listener
		// cannot inherit the wrong answer by default.
		if servesWebSocketUpgrades && websocket.IsWebSocketUpgrade(fiberCtx) {
			return fiberCtx.Next()
		}
		if healthReporter.IsHealthy() {
			fiberCtx.Status(http.StatusOK)
			return fiberCtx.SendString("Health status OK")
		} else {
			fiberCtx.Status(http.StatusServiceUnavailable)
			return fiberCtx.SendString("Health status Failure")
		}
	})

	return app
}

// listenerAppOption adjusts createAndSetupBaseAppListener for one listener.
type listenerAppOption struct {
	// configure adjusts the app's configuration before the app is built: REST answers what the web
	// framework refuses itself (restFrameworkErrorHandler).
	configure func(*fiber.Config)
	// faviconGetOnly keeps the favicon route to GET and HEAD: any other method on /favicon.ico reaches
	// the listener's own routes, which refuse it in the listener's own reply (REST, MAG-5255). Without
	// it the favicon route answers it with a bare 405.
	faviconGetOnly bool
}

// setCORSResponseHeaders sets the CORS headers every reply of a listener carries, so a browser can
// read it: Access-Control-Allow-Origin ("*" by default; a --cors-origin list answers with the
// caller's own origin when listed, and Vary: Origin) and Access-Control-Expose-Headers. A reply the
// listener writes before its routes run, the REST listener's refusals of what the web framework
// refused, sets them itself (MAG-5255).
func setCORSResponseHeaders(c *fiber.Ctx, cmdFlags common.ConsumerCmdFlags) {
	origin, send, vary := common.CORSAllowOrigin(cmdFlags.OriginFlag, c.Get(fiber.HeaderOrigin))
	if send {
		c.Set("Access-Control-Allow-Origin", origin)
	}
	if vary {
		c.Vary(fiber.HeaderOrigin)
	}
	// Expose selected response headers to browser JS. Access-Control-Expose-
	// Headers must be present on the ACTUAL response (not just the preflight)
	// for fetch() to read a non-simple header like Router-Provider-Address.
	// Empty flag => header omitted (only simple response headers readable).
	if cmdFlags.ExposeHeadersFlag != "" {
		c.Set("Access-Control-Expose-Headers", cmdFlags.ExposeHeadersFlag)
	}
}

func truncateAndPadString(s string, maxLength int) string {
	// Truncate to a maximum length
	if len(s) > maxLength {
		s = s[:maxLength]
	}

	// Pad with empty strings if the length is less than the specified maximum length
	s = fmt.Sprintf("%-*s", maxLength, s)

	return s
}

func GetTimeoutInfo(chainMessage ChainMessageForSend) common.TimeoutInfo {
	return common.TimeoutInfo{
		CU:       chainMessage.GetApi().ComputeUnits,
		Hanging:  IsHangingApi(chainMessage),
		Stateful: GetStateful(chainMessage),
	}
}

func IsUrlWebSocket(urlToParse string) (bool, error) {
	u, err := url.Parse(urlToParse)
	if err != nil {
		return false, err
	}

	return u.Scheme == "ws" || u.Scheme == "wss", nil
}
