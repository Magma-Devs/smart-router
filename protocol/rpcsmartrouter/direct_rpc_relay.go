package rpcsmartrouter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/fullstorydev/grpcurl"
	"github.com/goccy/go-json"
	"github.com/golang/protobuf/proto"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/tracing"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc/codes"
)

// DirectRPCRelaySender handles sending relay requests directly to RPC endpoints
// (bypassing the provider-relay protocol)
type DirectRPCRelaySender struct {
	directConnection routersession.DirectRPCConnection
	// endpointName is the provider's name in the router's configuration, which the config loader
	// refuses to leave empty. relay_end and the logs name the upstream by it (upstreamName).
	endpointName        string
	originalRequestData []byte             // Original request bytes (for batch support)
	chainID             string             // The listener's chain, for its scope on the JSON-RPC path (chainScope)
	chainFamily         common.ChainFamily // Chain family for Tier 2 classification (-1 if unknown)
	groupLabel          string             // Cross-validation group label of this provider (may be empty)
	// replyHeaderDirectives is the reply-direction header directives of the relay's API
	// interface, resolved by the server from the chain parser across every collection of
	// the interface (ChainParser.ReplyHeaderDirectives). SendDirectRelay keeps these
	// upstream headers, and the matched collection's own, in the reply; a sender built
	// without them (tests) runs on the matched collection alone. MAG-3104.
	replyHeaderDirectives []*spectypes.Header
}

// maxGRPCResponseSizeForBlockExtraction is the threshold above which gRPC block-height
// extraction is skipped (MAG-2557).
//
// The value is derived, not chosen. The cap has to sit ABOVE the largest response we
// legitimately want to parse, because on gRPC the biggest response IS the block source:
// GET_BLOCKNUM resolves to cosmos.base.tendermint.v1beta1.Service/GetLatestBlock across the
// Cosmos family (AKASH, BABYLON, COSMOSSDK, DYDX, KAVA, SEI) — the whole block, every tx
// included — and it is the chain's tip. (GET_BLOCK_BY_NUM's GetBlockByHeight is the same
// size but is never parsed here: its rule reads a hash, see resultRuleReadsBlockHash.)
//
// The ceiling to clear is therefore the largest block a chain can legally produce: its
// consensus block.max_bytes — 4 MB on dYdX, 3 MB on Osmosis, 2 MB on Cosmos Hub, and
// Tendermint's own default 21 MB. 32 MB is the next power of two above that default. A cap
// below it fires only on full blocks — during congestion, silently, exactly when tip
// accuracy matters most.
//
// Deliberately not the transport's own MaxCallRecvMsgSize (512 MB): gRPC refuses to decode
// a message larger than that before extraction ever runs, so a cap set there could never
// fire. It would read as a guard and behave as none. It is defense in depth: extraction
// returns early unless the method carries a spec parse_directive, and only ~17 exist across
// all 55 gRPC collections in the catalog.
const maxGRPCResponseSizeForBlockExtraction = 32 * 1024 * 1024 // 32 MB

// maxJSONRPCResponseSizeForBlockExtraction is the threshold above which JSON-RPC
// block-height extraction is skipped: 1 MiB, the value this path carried before MAG-2557
// folded it into the gRPC cap.
//
// Unlike gRPC, a JSON-RPC reply above 1 MiB is almost never a tip. The tip methods
// (eth_blockNumber, Tendermint status, Solana getLatestBlockhash) answer in bytes, and the
// router's tip does not depend on this path: the per-endpoint ChainTracker polls it, and
// Solana harvests result.context.slot separately. What reaches the cap is the heavy
// traffic — eth_getLogs, full-transaction blocks, traces — where decoding the reply to read
// one field costs tens of milliseconds and tens of MB per request.
//
// What skipping gives up, for replies above the cap only:
//   - eth_getBlockByNumber("latest", true) on a full block no longer feeds the tip harvest
//     (the ChainTracker poll still does), and at cache-write time its block is unknown, so
//     the stale-head guard in tryCacheWriteResolved cannot tell a lagging node's head from
//     the tip's for that reply.
//   - A block or receipt fetched by hash above the cap has no block to settle on
//     (byHashFinalized), so it takes the short non-finalized cache lifetime.
//   - The Provider-Latest-Block response header carries the endpoint's observed tip
//     instead of the reply's block.
const maxJSONRPCResponseSizeForBlockExtraction = 1 * 1024 * 1024 // 1 MiB

// extractBlockHeightFromJSONResponse extracts block height using spec-driven parsing.
// This works for any API interface (EVM, Tendermint, etc.) by using the chain's
// parse directives defined in the spec. Falls back to EVM-specific parsing for
// backwards compatibility when parse directive is not available.
func extractBlockHeightFromJSONResponse(
	responseData []byte,
	chainMessage chainlib.ChainMessage,
) int64 {
	// Guard: skip block extraction for large responses. Parsing a multi-MB response to read
	// one field is expensive (CPU + GC pressure) and a reply that large is almost never a
	// tip — see maxJSONRPCResponseSizeForBlockExtraction for what the skip gives up.
	// Per-endpoint ChainTracker provides block tracking independently when it fires.
	if len(responseData) > maxJSONRPCResponseSizeForBlockExtraction {
		utils.FormatDebug("skipping block extraction for large response",
			utils.LogAttr("response_size", len(responseData)),
			utils.LogAttr("threshold", maxJSONRPCResponseSizeForBlockExtraction),
			utils.LogAttr("method", chainMessage.GetApi().Name),
		)
		return 0
	}

	// First try spec-driven parsing (works for all API interfaces including Tendermint)
	parseDirective := chainMessage.GetParseDirective()
	if parseDirective != nil && !resultRuleReadsBlockHash(parseDirective) {
		parserInput, err := chainlib.FormatResponseForParsing(
			&pairingtypes.RelayReply{Data: responseData},
			chainMessage,
		)
		if err == nil {
			parsedInput := parser.ParseBlockFromReply(
				parserInput,
				parseDirective.ResultParsing,
				parseDirective.Parsers,
			)
			if block := parsedInput.GetBlock(); block > 0 {
				return block
			}
		}
	}

	// Fallback to EVM-specific parsing for backwards compatibility
	return extractBlockHeightFromEVMResponse(responseData, chainMessage.GetApi().Name)
}

// resultRuleReadsBlockHash reports whether a parse directive's result rule reads a block
// hash rather than a height, so running it as a height parse can only fail. A
// GET_BLOCK_BY_NUM rule exists so the chain tracker can fetch the hash of block N — its
// only reader is ParseBlockHashFromReplyAndDecode — and every spec points it at one
// (Solana getBlock reads result.blockhash, EVM eth_getBlockByNumber result.hash, Cosmos
// GetBlockByHeight blockId.hash). Those are the largest replies a chain serves, and the
// parse decodes the whole of one to reach the field: a 5 MB Solana block cost 33 ms and
// 786k allocations per reply to learn nothing. Skipping it changes no result — a method
// that carries a height still reaches the EVM fallback, which reads result.number itself.
func resultRuleReadsBlockHash(parseDirective *spectypes.ParseDirective) bool {
	return parseDirective.FunctionTag == spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM
}

// extractSolanaContextSlot returns result.context.slot from a SINGLE successful Solana
// JSON-RPC response, and whether it was found. Solana stamps most successful responses
// (getBalance, getAccountInfo, getLatestBlockhash, ...) with the slot the query was
// processed at, which is the node's current tip — unlike an EVM historical block. It is
// deliberately strict (MAG-2159 finding 2):
//   - single response objects only; a JSON-RPC batch (top-level array) returns false,
//     since per-call slots can't be attributed to one endpoint tip;
//   - successful responses only (a present, non-null "error" member → false);
//   - only the nested result.context.slot envelope — a bare numeric "slot" elsewhere is
//     NOT interpreted, avoiding coincidental matches — and only a positive integer.
//
// It never decodes the reply (MAG-3843): it reads result.context.slot by path, and the error
// member only once a slot is found. Decoding copied the whole body first, on every Solana reply.
// The path read does not validate the reply, and the relay checks json.Valid only on 2xx
// replies while the harvest also runs on 4xx ones, so a body that does not close its top-level
// object yields no slot: a cut inside the slot's digits would otherwise read as a smaller slot
// than the node wrote. A member that appears twice counts the first time, and member names match
// exactly. A result that is not an object is recognised from its first byte (see
// resultIsNotAnObject): the path read would otherwise walk every element of a list.
//
// The caller (tipBlockFromRelay) additionally gates on chain family so this is never
// applied to non-Solana chains.
func extractSolanaContextSlot(data []byte) (int64, bool) {
	trimmed := bytes.TrimLeft(data, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0, false // not a single JSON object (e.g. a batch array)
	}
	if end := bytes.TrimRight(trimmed, " \t\r\n"); end[len(end)-1] != '}' {
		return 0, false // cut short: the top-level object never closes
	}
	if resultIsNotAnObject(trimmed) {
		return 0, false // a list, a number, a string or null: no context to find
	}
	// The slot first: a reply without one never pays for the second read.
	slot := gjson.GetBytes(trimmed, "result.context.slot")
	if slot.Type != gjson.Number {
		return 0, false
	}
	value, err := strconv.ParseInt(slot.Raw, 10, 64)
	if err != nil || value <= 0 {
		return 0, false // a fraction, an exponent, out of range, or not positive
	}
	if errorMember := gjson.GetBytes(trimmed, "error"); errorMember.Exists() && errorMember.Type != gjson.Null {
		return 0, false // JSON-RPC error response
	}
	return value, true
}

// resultIsNotAnObject reports whether the top-level result member of obj, a JSON object, holds
// something other than an object: a list, a number, a string or null. Solana answers
// getProgramAccounts (without withContext), getSignaturesForAddress and getBlocks with a list,
// which cannot carry result.context.slot, and gjson would walk every element to find that out.
// This reads only the members in front of result: "jsonrpc", and "id", which some upstreams
// (tatum) write first, so a fixed prefix would not do.
//
// It answers false whenever it cannot tell cheaply: a member in front of result that holds an
// object or a list, an escaped member name, no result at all, or bytes that are not a reply. The
// caller then does the full read, so this only saves work. Two kinds of reply read differently
// from the path read alone, both as main's decode read them: one with two result members, the
// first not an object (the first decides; gjson goes on to the second), and bytes that are not
// valid JSON (no slot; gjson reads leniently and can find one). No node sends either.
func resultIsNotAnObject(obj []byte) bool {
	i := resultValueIndex(obj)
	return i >= 0 && obj[i] != '{'
}

// resultValueIndex returns the index in obj, a JSON object, at which the value of its top-level
// result member starts, reading only the members in front of it by the rules resultIsNotAnObject
// describes. It returns -1 whenever it cannot tell cheaply.
func resultValueIndex(obj []byte) int {
	i := 1 // past the opening brace
	for {
		i = rpcInterfaceMessages.SkipJSONWhitespace(obj, i)
		if i >= len(obj) || obj[i] != '"' {
			return -1
		}
		nameEnd := bytes.IndexByte(obj[i+1:], '"')
		if nameEnd < 0 {
			return -1
		}
		name := obj[i+1 : i+1+nameEnd]
		if bytes.IndexByte(name, '\\') >= 0 {
			return -1 // an escaped name; leave it to the full read
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(obj, i+nameEnd+2)
		if i >= len(obj) || obj[i] != ':' {
			return -1
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(obj, i+1)
		if i >= len(obj) {
			return -1
		}
		if string(name) == "result" {
			return i
		}
		if i = skipJSONScalar(obj, i); i < 0 {
			return -1
		}
		i = rpcInterfaceMessages.SkipJSONWhitespace(obj, i)
		if i >= len(obj) || obj[i] != ',' {
			return -1 // the object ended, or a member was malformed, before result
		}
		i++
	}
}

// skipJSONScalar returns the index just past the string, number, true, false or null that
// starts at b[i]. It returns -1 for an object or a list, which it does not step over, and for a
// value that is cut short.
func skipJSONScalar(b []byte, i int) int {
	switch b[i] {
	case '{', '[':
		return -1
	case '"':
		for j := i + 1; j < len(b); j++ {
			switch b[j] {
			case '\\':
				j++ // the escaped byte cannot close the string
			case '"':
				return j + 1
			}
		}
		return -1
	}
	for j := i; j < len(b); j++ {
		switch b[j] {
		case ',', '}', ']', ' ', '\t', '\r', '\n':
			if j == i {
				return -1
			}
			return j
		}
	}
	return -1
}

// extractBlockHeightFromEVMResponse extracts block height from EVM JSON-RPC responses.
// This is a fallback for EVM chains when spec-driven parsing doesn't yield results.
//
// Only methods known to return block height info are parsed. All other methods
// (e.g. debug_traceTransaction, trace_replayBlockTransactions) return 0 immediately
// without any JSON parsing, avoiding expensive full
func extractBlockHeightFromEVMResponse(responseData []byte, method string) int64 {
	switch method {
	case "eth_blockNumber":
		result, err := unmarshalEVMResponseData(responseData)
		if err != nil {
			return 0
		}
		// Response: {"result": "0x12a7b5c"}
		if hexStr, ok := result.(string); ok {
			if len(hexStr) > 2 && hexStr[:2] == "0x" {
				if block, err := strconv.ParseInt(hexStr[2:], 16, 64); err == nil {
					return block
				}
			}
		}

	case "eth_getBlockByNumber", "eth_getBlockByHash", "eth_getUncleByBlockHashAndIndex":
		result, err := unmarshalEVMResponseData(responseData)
		if err != nil {
			return 0
		}
		// Response: {"result": {"number": "0x12a7b5c", ...}}
		if blockObj, ok := result.(map[string]interface{}); ok {
			if numberHex, ok := blockObj["number"].(string); ok && len(numberHex) > 2 {
				if block, err := strconv.ParseInt(numberHex[2:], 16, 64); err == nil {
					return block
				}
			}
		}

	case "eth_getTransactionReceipt", "eth_getTransactionByHash", "eth_getTransactionByBlockHashAndIndex":
		result, err := unmarshalEVMResponseData(responseData)
		if err != nil {
			return 0
		}
		// Response: {"result": {"blockNumber": "0x12a7b5c", ...}}; a pending or unknown
		// transaction answers null and yields 0, which the cache write reads as
		// "no block, never settled" (byHashFinalized).
		if receiptObj, ok := result.(map[string]interface{}); ok {
			if blockNumHex, ok := receiptObj["blockNumber"].(string); ok && len(blockNumHex) > 2 {
				if block, err := strconv.ParseInt(blockNumHex[2:], 16, 64); err == nil {
					return block
				}
			}
		}

	case "eth_getLogs":
		// Response: {"result": [{"blockNumber": "0x12a7b5c"}, ...]}
		result, err := unmarshalEVMResponseData(responseData)
		if err != nil {
			return 0
		}
		if logsArray, ok := result.([]interface{}); ok && len(logsArray) > 0 {
			if firstLog, ok := logsArray[0].(map[string]interface{}); ok {
				if blockNumHex, ok := firstLog["blockNumber"].(string); ok && len(blockNumHex) > 2 {
					if block, err := strconv.ParseInt(blockNumHex[2:], 16, 64); err == nil {
						return block
					}
				}
			}
		}
	}

	utils.FormatDebug("EVM fallback: no block height for method",
		utils.LogAttr("method", method),
		utils.LogAttr("response_size", len(responseData)),
	)
	return 0
}

func unmarshalEVMResponseData(responseData []byte) (interface{}, error) {
	var jsonResponse struct {
		Result interface{} `json:"result"`
	}
	if err := json.Unmarshal(responseData, &jsonResponse); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response data: %w", err)
	}
	return jsonResponse.Result, nil
}

// extractBlockHeightFromGRPCResponse extracts block height from gRPC response using spec-driven parsing.
// This follows the same pattern as ChainFetcher.FetchLatestBlockNum() for consistency.
// Returns 0 if parsing fails or no block height is available in the response.
// parsing is the request's message carrying the method's descriptor (GrpcMessage.WithParsingData),
// a copy of its own: the request's message is shared by every provider answering it.
func extractBlockHeightFromGRPCResponse(
	responseData []byte,
	chainMessage chainlib.ChainMessage,
	parsing *rpcInterfaceMessages.GrpcMessage,
) int64 {
	// Guard: skip block extraction for pathologically large responses (MAG-2557).
	// Extraction here is not a single parse but a three-step expansion — proto.Unmarshal
	// into a dynamic.Message, MarshalJSON of that message, then a []byte copy of the
	// resulting string (grpcMessage.NewParsableRPCInput). Each step allocates a fresh
	// full-size representation, and JSON is several times the width of the packed proto it
	// came from, so an oversized response multiplies into the router's heap.
	//
	// See maxGRPCResponseSizeForBlockExtraction for why the cap sits above every legal block
	// rather than at some smaller round number. Per-endpoint ChainTracker provides block
	// tracking independently as a fallback when it does fire.
	if len(responseData) > maxGRPCResponseSizeForBlockExtraction {
		utils.FormatDebug("skipping gRPC block extraction for large response",
			utils.LogAttr("response_size", len(responseData)),
			utils.LogAttr("threshold", maxGRPCResponseSizeForBlockExtraction),
			utils.LogAttr("method", chainMessage.GetApi().Name),
		)
		return 0
	}

	// Get parse directive from chain message (contains spec-defined parsing rules)
	parseDirective := chainMessage.GetParseDirective()
	if parseDirective == nil || resultRuleReadsBlockHash(parseDirective) {
		return 0
	}

	// Format the reply for parsing with the descriptor parsing carries.
	if len(responseData) == 0 {
		return 0
	}
	parserInput, err := parsing.NewParsableRPCInput(responseData)
	if err != nil {
		utils.FormatTrace("failed to format gRPC response for block parsing",
			utils.LogAttr("error", err))
		return 0
	}

	// Parse block height using spec-driven rules (same as ChainFetcher)
	parsedInput := parser.ParseBlockFromReply(
		parserInput,
		parseDirective.ResultParsing,
		parseDirective.Parsers,
	)

	return parsedInput.GetBlock()
}

// createGRPCFormatter creates a grpcurl.Formatter for converting protobuf messages to JSON.
// This is needed for parsing gRPC responses to extract block heights.
// The formatter uses the method descriptor's output type to properly format the response.
func createGRPCFormatter(methodDesc *desc.MethodDescriptor) grpcurl.Formatter {
	return func(msg proto.Message) (string, error) {
		// The message should be a dynamic.Message from protoreflect
		dynMsg, ok := msg.(*dynamic.Message)
		if !ok {
			// Try to marshal using standard JSON for other proto types
			jsonBytes, err := json.Marshal(msg)
			if err != nil {
				return "", fmt.Errorf("failed to marshal proto message: %w", err)
			}
			return string(jsonBytes), nil
		}

		// Use dynamic message's JSON marshaling (matches grpcurl behavior)
		jsonBytes, err := dynMsg.MarshalJSON()
		if err != nil {
			return "", fmt.Errorf("failed to marshal dynamic message to JSON: %w", err)
		}
		return string(jsonBytes), nil
	}
}

// upstreamName names the upstream in the result and the logs: its provider name, or, for a sender
// built without one, its url's fingerprint, the url label of its per-url series. Never empty: an
// empty provider names a cache answer (relaycore's servedFromCache).
func (d *DirectRPCRelaySender) upstreamName() string {
	if d.endpointName != "" {
		return d.endpointName
	}
	return metrics.URLFingerprint(d.directConnection.GetURL())
}

// logName names the upstream in the sender's log lines: its provider name and its url's
// fingerprint (metrics.NodeLogName), which config_effective maps to the provider's url.
func (d *DirectRPCRelaySender) logName() string {
	return metrics.NodeLogName(d.endpointName, d.directConnection.GetURL())
}

// namedError is err with the node named as relay_end names it: the url's host as upstreamName,
// an IP address as [address] (common.WithNodeAddressAs). errors.Is and errors.As still reach err.
func (d *DirectRPCRelaySender) namedError(err error) error {
	return common.WithNodeAddressAs(err, d.directConnection.GetURL(), d.upstreamName())
}

// sanitizeEndpointURL is the url's host and port, without its user, path and query, for the text
// of the subscription pools' errors, in which the managers name the node as relay_end does
// (common.WithNodeAddressAs). No log line names a node by it (metrics.NodeLogName).
func sanitizeEndpointURL(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		// If parsing fails, return a generic identifier
		return "endpoint"
	}

	// Return just the hostname (no path, no query params which might contain API keys)
	host := parsed.Host
	if host == "" {
		host = parsed.Hostname()
	}

	// If hostname is also empty, use scheme + opaque
	if host == "" {
		return "endpoint"
	}

	return host
}

// chainScope is the scope the JSON-RPC path classifies a reply in: the chain's (common.ChainScopeOf),
// so a chain of another family that serves EVM JSON-RPC reads the EVM node software's rows. A sender
// built without a chain id (tests) is scoped by its family.
func (d *DirectRPCRelaySender) chainScope() common.ChainScope {
	if d.chainID == "" {
		return common.FamilyScope(d.chainFamily)
	}
	return common.ChainScopeOf(d.chainID)
}

// SendDirectRelay sends a relay request directly to an RPC endpoint
// SendDirectRelay routes to the appropriate protocol handler (JSON-RPC or REST)
//
// attemptBudget is how long this attempt may live, NOT the interval before another endpoint is
// tried — that stays in the state machine's ticker. See sendRelayToDirectEndpoints.
func (d *DirectRPCRelaySender) SendDirectRelay(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	attemptBudget time.Duration,
) (*common.RelayResult, error) {
	apiCollection := chainMessage.GetApiCollection()
	result, err := d.sendForInterface(ctx, chainMessage, apiCollection, attemptBudget)
	// relay_end names the upstream by provider, so the error it records and SendRelay returns names
	// the node so too, and an IP address as [address]. errors.Is and errors.As still reach the cause,
	// which the classifiers read. The reply to a relay no node answered is built from the cause under
	// the registry wrapper, which relaycore names the same way (common.NodeAddressAsIn).
	err = d.namedError(err)
	if result != nil && result.Reply != nil {
		// An upstream's headers reach the client only through this filter (MAG-3104). It
		// runs here, once, for every transport and every arm of the senders, a gRPC error
		// body returned as a result included; the senders hand it the raw set. A gRPC
		// node's trailers pass the same filter (MAG-5129).
		result.Reply.Metadata = common.FilterUpstreamReplyMetadata(result.Reply.Metadata, d.replyHeaderDirectives, apiCollection.Headers)
		result.Reply.Trailers = common.FilterUpstreamReplyMetadata(result.Reply.Trailers, d.replyHeaderDirectives, apiCollection.Headers)
	}
	return result, err
}

// sendForInterface dispatches to the sender for the API interface of the matched collection.
func (d *DirectRPCRelaySender) sendForInterface(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	apiCollection *spectypes.ApiCollection,
	attemptBudget time.Duration,
) (*common.RelayResult, error) {
	// A write's HTTP sender reads an answer from a later hop of a redirect as one that may have run
	// (routersession.WithWriteRequest, MAG-5256).
	if chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		ctx = routersession.WithWriteRequest(ctx)
	}
	switch apiCollection.CollectionData.ApiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		return d.sendJSONRPCRelay(ctx, chainMessage, attemptBudget)

	case spectypes.APIInterfaceRest:
		return d.sendRESTRelay(ctx, chainMessage, attemptBudget)

	case spectypes.APIInterfaceGraphQL:
		return d.sendGraphQLRelay(ctx, chainMessage, attemptBudget)

	case spectypes.APIInterfaceGrpc:
		return d.sendGRPCRelay(ctx, chainMessage, attemptBudget)

	default:
		return nil, fmt.Errorf("unsupported API interface for direct RPC: %s", apiCollection.CollectionData.ApiInterface)
	}
}

// sendJSONRPCRelay handles JSON-RPC requests (Phase 3 implementation)
// Fixed to address gaps: header semantics, timeout overrides, response headers
func (d *DirectRPCRelaySender) sendJSONRPCRelay(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	attemptBudget time.Duration,
) (*common.RelayResult, error) {
	// Use NodeUrl.LowerContextTimeoutWithDuration for per-endpoint timeout overrides
	// This allows operators to configure extended timeouts for heavy RPCs (debug_traceTransaction, etc.)
	nodeUrl := d.directConnection.GetNodeUrl()
	requestCtx, cancel := nodeUrl.LowerContextTimeoutWithDuration(ctx, attemptBudget)
	defer cancel()

	// STEP 1: Use original request bytes (supports batch requests)
	// For batch requests, we MUST use the original JSON because JsonrpcBatchMessage
	// has a non-exported 'batch' field that cannot be marshaled.
	// This approach works for both single and batch requests.
	// A UTF-8 byte order mark ahead of the request is not sent on: the router read the request
	// without it (rpcInterfaceMessages.TrimUTF8BOM), and a node that refuses it, as geth does with
	// -32700, would turn down bytes the router chose to read (MAG-5248, NODE_PARSE_ERROR is a node's
	// -32700 to a request the router parsed as valid JSON). Every check below reads the same bytes
	// the node gets.
	requestData := rpcInterfaceMessages.TrimUTF8BOM(d.originalRequestData)
	if len(requestData) == 0 {
		// Fallback: marshal the RPC message (should not happen in normal flow)
		rpcMessage := chainMessage.GetRPCMessage()
		var err error
		requestData, err = json.Marshal(rpcMessage)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal RPC message: %w", err)
		}
	}

	endpointIdentifier := d.logName()

	utils.FormatTrace("sending direct RPC request",
		utils.LogAttr("endpoint", endpointIdentifier),
		utils.LogAttr("protocol", d.directConnection.GetProtocol()),
		utils.LogAttr("method", chainMessage.GetApi().Name),
		utils.LogAttr("timeout", attemptBudget),
	)

	// Use DoHTTPRequest with []Metadata (preserves duplicates, supports delete semantics)
	// Instead of map[string]string which loses duplicates and doesn't support delete (empty = delete)
	httpDoer, ok := d.directConnection.(routersession.HTTPDirectRPCDoer)
	if !ok {
		return nil, fmt.Errorf("connection does not support HTTP requests (protocol: %s)", d.directConnection.GetProtocol())
	}

	// A split batch's part that holds one request goes as a one-element batch (Part I R-O: "each as a
	// one-element batch"), and the request reads its node's 2xx answer out of the array below, so
	// every rule for a single request (its verdict, its hash, the cache) reads it as before. A node
	// answers a batch with a 200 array where it answers the request alone otherwise, such as bitcoind's
	// JSON-RPC 1.0 error under HTTP 500. A write part's array is read per element first
	// (oneElementWriteAnswer).
	sent := requestData
	oneElementBatch := false
	if isSplitPart(ctx) {
		sent, oneElementBatch = asOneElementBatch(requestData)
	}

	// Each request goes upstream under an id the router assigns, and the reply gets the caller's back
	// (restoreCallerIDs, MAG-5279 item 2). requestData is the caller's own bytes, shared with the cache
	// key and the other attempts, so it is never written to. A chain whose node software sends no reply
	// id (the XRP Ledger's) is not held to one (repliesCarryNoID). One object answering a batch is read
	// by the single-write rules when the batch holds a write (holdsWrite), else as a read batch's
	// (readBatchErrorObject).
	wire := withWireIDs(sent)
	wire.noReplyIDs = repliesCarryNoID(d.chainScope())
	wire.holdsWrite = chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS

	// Build HTTP request params (same as REST path for consistency)
	// A JSON-RPC or Tendermint RPC request follows no redirect (rulebook Part IV, Appendix C row 16;
	// MAG-5248 item 7): the url is configured to answer itself, and a POST behind a 301, 302 or 303
	// would reach the next hop as a GET without its body.
	httpParams := routersession.HTTPRequestParams{
		Method:      "POST",
		URL:         nodeUrl.Url,
		Body:        wire.body,
		Headers:     chainMessage.GetRPCMessage().GetHeaders(), // Preserves duplicates, empty value = delete
		ContentType: common.JSONContentType,
		Redirects:   routersession.RedirectsNever,
	}
	// A client's Tendermint GET goes to the node as that GET, with the client's own path and query
	// and no body. It used to be rewritten into a JSON-RPC POST built from the parsed method and
	// params (MAG-5267); the router is a proxy (Part I R-0). The parsed message still drives routing
	// and caching. CometBFT serves both forms on the same port.
	uriGET := false
	if tendermintMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage); ok {
		if uri, fromURI := tendermintMessage.URIRequest(); fromURI {
			fullURL, err := tendermintURIRequestURL(nodeUrl, uri)
			if err != nil {
				return nil, fmt.Errorf("failed to build Tendermint RPC URL: %w", err)
			}
			httpParams.Method, httpParams.URL, httpParams.Body = http.MethodGet, fullURL, nil
			uriGET = true
			// A GET has no body, so no id went upstream and there is none to restore.
			wire = nil
		}
	}

	requestCtx, span := tracing.StartClientSpan(requestCtx, tracing.SpanSendJSONRPCRelay)
	defer span.End()
	tracing.RecordHTTPRequest(span, httpParams.Method, httpParams.URL, d.logName())
	httpParams.Headers = tracing.InjectHTTP(requestCtx, httpParams.Headers)

	// STEP 3: Send request using DoHTTPRequest (returns headers + body)
	call := beginProviderCall(requestCtx)
	response, err := httpDoer.DoHTTPRequest(requestCtx, httpParams)
	latency := call.end()
	tracing.RecordHTTPResponse(span, response)

	if err != nil {
		tracing.RecordError(span, d.namedError(err))
		utils.FormatDebug("direct RPC request failed",
			utils.LogAttr("endpoint", endpointIdentifier),
			utils.LogAttr("protocol", d.directConnection.GetProtocol()),
			utils.LogAttr("error", d.namedError(err).Error()),
			utils.LogAttr("latency", latency),
		)
		return nil, classifyAndWrapIn(err, d.chainScope(), common.TransportJsonRPC)
	}

	statusCode := response.StatusCode
	// A node's answer under any status but a 2xx is decoded from its Content-Encoding before anything
	// reads it (routersession.HTTPDirectRPCResponse.DecodeAnswer, rulebook Part I R-A): every reading
	// below, the ones that decide which way the reply goes included, reads the node's text, and the
	// reply carries it decoded, without the Content-Encoding (MAG-6466).
	upstreamCoding, undecodable := response.DecodeAnswer()
	// A split batch's part pairs its reply with its requests on the router's ids, read here before the
	// caller's go back on (notePairing): a request the caller sent under id null and a node's own null-id
	// object read the same once they are.
	var answers []int
	if isSplitPart(ctx) {
		answers = wire.replyAnswers(response.Body)
	}
	// A failed reply is already read by its status, so its ids are restored where they pair and left
	// where they do not; a 2xx is checked below.
	responseData := response.Body
	if statusCode < 200 || statusCode >= 300 {
		responseData, _ = wire.restoreCallerIDs(responseData, false)
	}

	// A redirect is never followed (RedirectsNever, MAG-5248 item 7), and it is the node's reply
	// (rulebook R-A): read below as a node error, unknown whatever its body, never its Location.

	// Handle HTTP error status codes. A client's Tendermint GET that the node answered with its
	// JSON-RPC error is the exception (uriServerErrorIsNodeReply): that 5xx is the node's reply, and
	// it goes on below to be read by its body, as the same error over POST is.
	if statusCode >= 500 && !(uriGET && uriServerErrorIsNodeReply(statusCode, responseData)) {
		utils.FormatDebug("direct RPC request returned server error",
			utils.LogAttr("endpoint", endpointIdentifier),
			utils.LogAttr("status", statusCode),
			utils.LogAttr("latency", latency),
		)
		notePairing(ctx, responseData, answers)
		// The upstream's own status line goes with it, for the client reply (MAG-4218). A body the
		// router cannot decode is still in its coding here, and the error reads it so
		// (BodyUndecodable): it is not forwarded. The log names the coding either way (MAG-6466).
		httpErr := routersession.NewHTTPStatusError(statusCode, response.Status, response.Headers, responseData)
		httpErr.ContentEncoding = upstreamCoding
		_, wrapped := classifyDirectRPCErrorWithSpecRows(httpErr, d.chainScope(),
			specRowsRequestOf(d.chainID, apiInterfaceOfMessage(chainMessage), chainMessage))
		return nil, wrapped
	}
	// Any other answer the router cannot decode is not read, as an answer in a lone gzip that inflates
	// past the bound is not (routersession.readHTTPResponseBody): another provider is asked, and the
	// client gets the router's NO_PROVIDER_ANSWER when none answers. A 429 is the exception: it goes
	// on as it came, and relayInnerDirect fails it on its status, so the client gets the node's 429
	// with its Retry-After and no body (MAG-6466).
	if undecodable != nil && statusCode != http.StatusTooManyRequests {
		return nil, classifyAndWrapIn(fmt.Errorf("failed reading response: %w", undecodable), d.chainScope(), common.TransportJsonRPC)
	}

	utils.FormatTrace("direct RPC request succeeded",
		utils.LogAttr("endpoint", endpointIdentifier),
		utils.LogAttr("latency", latency),
		utils.LogAttr("status_code", statusCode),
		utils.LogAttr("response_size", len(responseData)),
	)

	// Transport-level malformed detection. A JSON-RPC upstream that responds
	// with 2xx + a body that fails json.Valid (truncated bytes, corrupted
	// content) is classified as a transport failure here so it flows through
	// the same retry/MarkUnhealthy plumbing as a connection RST or EOF — and
	// gets attributed as a ProtocolError in dashboards rather than a node
	// error. Schema-level malformation (well-formed JSON missing required
	// fields) is detected later by CheckResponseError on the node-error path.
	if statusCode >= 200 && statusCode < 300 && len(responseData) > 0 && !json.Valid(responseData) {
		utils.FormatDebug("direct RPC response is not valid JSON",
			utils.LogAttr("endpoint", endpointIdentifier),
			utils.LogAttr("status_code", statusCode),
			utils.LogAttr("response_size", len(responseData)),
		)
		return nil, classifyAndWrapIn(
			fmt.Errorf("malformed JSON-RPC response: body is not valid JSON"),
			d.chainScope(), common.TransportJsonRPC,
		)
	}

	// The caller's ids go back onto a 2xx in place of the router's. A reply that answers ids the router
	// did not send, answers a request twice or not at all, or holds more replies than requests does not
	// pair with this request: the provider is at fault (Part I §1, C5; Part IV row 30), filed
	// NODE_MALFORMED_REPLY (MAG-5248's code for a reply that does not answer the request sent). A read's
	// such reply is still the node's reply (markUnpairedReply): a single read is asked of another
	// provider, a batch is not asked again (R-O), and the client gets the node's reply when no provider
	// answers (Part IV §3.7). A write's copy so answered may have run and its reply cannot be read for
	// the outcome, so it stays a failed attempt, never sent again. A batch that holds a write refused
	// whole by an array of one error element (go-ethereum's "batch too large") pairs: it is the node's
	// answer, read below by its code as main reads it (refusesWholeWriteBatch).
	var unpaired error
	// sentReply is the reply as the node sent it, under the router's ids: the batch check below
	// compares it with the bytes that went upstream (httpParams.Body).
	sentReply := responseData
	if statusCode >= 200 && statusCode < 300 {
		restored, err := wire.restoreCallerIDs(responseData, true)
		if err != nil {
			utils.FormatDebug("direct RPC reply does not pair with the request ids",
				utils.LogAttr("endpoint", endpointIdentifier),
				utils.LogAttr("error", err.Error()),
			)
			if chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
				// C5, the provider's fault: NODE_MALFORMED_REPLY, as a read's (markUnpairedReply).
				return nil, common.NewRouterErrorWrapping(common.RouterErrorNodeMalformedReply, err)
			}
			unpaired = err
		}
		responseData = restored
		if oneElementBatch && chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
			// A split batch's part of one write: the node's array is read per element (Part I R-O),
			// so its one element answers the write only when it carries the router's id for it. §1's
			// null-id -32600 / -32700 is that copy refusing it, which the split reads across every
			// copy (oneElementWriteAnswer, answeredByNullIDRefusal).
			var answersWrite bool
			if answers, answersWrite = oneElementWriteAnswer(responseData, answers); !answersWrite {
				return nil, common.NewRouterErrorWrapping(common.RouterErrorNodeMalformedReply,
					fmt.Errorf("%w: a write's one-element batch answered by an element under an id the router did not send", routersession.ErrReplyIDMismatch))
			}
		}
		if oneElementBatch {
			// The node's own element: a reply under an error status stays as the node sent it, so a
			// split batch's write keeps the element that rejects it (Part I R-O), and a reply that is
			// not one array of one element comes back as it is.
			responseData = answerOfOneElementBatch(responseData)
		}
	}
	notePairing(ctx, responseData, answers)

	// A 2xx that holds no JSON-RPC reply to a request owed one (an empty body, {}, an object with
	// neither result nor error), or a batch reply whose element count or ids do not match the batch
	// sent, is no answer: a provider fault, retried and blamed (rulebook Part IV, Appendix C rows 15
	// and 41; MAG-5248 items 6 and 8). The no-reply check reads every 2xx, a read's unpaired one too:
	// a read answered {} is no answer, whatever its id. The batch check compares the bytes that went
	// upstream (httpParams.Body) with the reply as the node sent it (sentReply), never the client's
	// bytes: see JSONRPCBatchReplyMismatch. It runs on every batch reply the pairing above did not
	// already find unpaired. On a batch sent under the router's ids it finds nothing more, but on a
	// chain whose node software sends no reply id (noReplyIDs), where the element count stays the only
	// check. On a batch sent as the caller wrote it (an id the router does not replace, withWireIDs),
	// which the pairing leaves alone, it is the only check, as before the router sent its own ids; it
	// does not pair a batch whose ids a node may read otherwise (batchIDsReadOtherwise).
	//
	// A read batch's such reply is still the node's reply (markUnpairedReply, Avi 2026-12-15, 956-8):
	// filed NODE_MALFORMED_REPLY, not sent again by default (R-O), and served to the client when no
	// provider answers (R-A: the router answers in a node's place only where R-C's closed list says;
	// R-K). Its strike goes through the node-error arm: held until another provider answers when the
	// reply carries the node's own error object (geth's array of one -32600, an error element under an
	// id the batch did not send), as any read's error document is (#914), and counted at once when it
	// carries none (a short array of results). A write batch's copy so answered may have run and its
	// reply cannot be read for the outcome, so it stays a failed attempt. A write batch answered by one
	// error element for the whole batch, as geth refuses a batch over its limit before running any
	// call in it, is not filed here: it is the node's error reply, read below as any failed write
	// batch's reply is and served as main serves it (writeBatchRefusedWhole; MAG-5248, 956-13).
	if statusCode >= 200 && statusCode < 300 && !uriGET {
		var noReply error
		switch {
		case common.JSONRPCReplyMissing(requestData, responseData):
			noReply = errors.New(noJSONRPCReplyText)
		case unpaired == nil && common.JSONRPCBatchReplyMismatch(httpParams.Body, sentReply) &&
			!writeBatchRefusedWhole(chainMessage, httpParams.Body, sentReply):
			if isReadRequest(chainMessage) {
				unpaired = errBatchReplyNotTheBatchs
			} else {
				noReply = errBatchReplyNotTheBatchs
			}
		}
		if noReply != nil {
			utils.FormatDebug("direct RPC response holds no JSON-RPC reply to the request",
				utils.LogAttr("endpoint", endpointIdentifier),
				utils.LogAttr("status_code", statusCode),
				utils.LogAttr("response_size", len(responseData)),
			)
			return nil, common.NewRouterErrorWrapping(common.RouterErrorNodeMalformedReply, noReply)
		}
	}

	// STEP 4: Check response for errors using chainMessage (with actual HTTP status). A batch reply is
	// walked once for both its verdict and whether an element failed beside a success (MAG-5810,
	// MAG-5061 item 3); any other reply is read by CheckResponseError alone. A failed answer was
	// decoded above, so this reads the node's text. A request of
	// notifications alone asks for no reply (wireRequest.onlyNotifications): a 2xx with an empty body is
	// the node's answer to it, not a malformed reply, so it scores no node error and is not asked again.
	hasError, errorMessage, hasFailedBatchElement := false, "", false
	answeredNotifications := wire.onlyNotifications() && statusCode >= 200 && statusCode < 300 && len(bytes.TrimSpace(responseData)) == 0
	if !answeredNotifications {
		var isBatch bool
		hasError, errorMessage, hasFailedBatchElement, isBatch = chainlib.CheckBatchResponse(chainMessage, responseData, statusCode)
		if !isBatch {
			hasError, errorMessage = chainMessage.CheckResponseError(responseData, statusCode)
		}
	}
	// 401, 402 and 403 are the provider refusing the router, whatever the body holds (rulebook Part
	// IV, 3.1; MAG-5248 item 1): a node error, read below as such even when the body looks like an
	// answer.
	if !hasError && common.RESTStatusRefusesRouter(statusCode) {
		hasError, errorMessage = true, http.StatusText(statusCode)
	}
	// A 1xx or a 3xx is the node's reply and never an answer (rulebook R-A; MAG-5248 round 2): a node
	// error whatever its body, read below as unknown.
	redirect := routersession.RedirectOrInformational(statusCode)
	if !hasError && redirect {
		hasError, errorMessage = true, http.StatusText(statusCode)
	}
	if hasError {
		utils.FormatDebug("RPC response contains error",
			utils.LogAttr("endpoint", endpointIdentifier),
			utils.LogAttr("error", errorMessage),
		)
		// Still return the response - the caller will handle the RPC error
	}

	// STEP 5: Build RelayResult compatible with existing smart router flow
	providerAddress := d.upstreamName()

	// Extract latest block from response if possible (for QoS sync tracking)
	// Uses spec-driven parsing for all API interfaces (EVM, Tendermint, etc.)
	latestBlockFromResponse := extractBlockHeightFromJSONResponse(responseData, chainMessage)

	// Convert response headers to metadata (same as REST path)
	// This enables Provider-Latest-Block, router-identified-node-error, and upstream hints
	responseMetadata := convertHTTPHeadersToMetadata(response.Headers)
	if redirect {
		// A redirect's Location is not passed on (rulebook R-A): the client gets the node's reply, not
		// the place it points to.
		responseMetadata = slices.DeleteFunc(responseMetadata, func(md pairingtypes.Metadata) bool {
			return http.CanonicalHeaderKey(md.Name) == "Location"
		})
	}

	// A 429 is not a node error whatever its body says, as on REST and GraphQL: the upstream refused
	// for rate before any node answered, and relayInnerDirect fails the attempt on the status alone.
	// CheckResponseError reads the body only, as its other callers need, and finds a prose or HTML
	// 429 a malformed reply, so the flag rode the failed relay out to the client as
	// router-identified-node-error: true on a request no node answered (MAG-3030). The classification
	// below still runs on hasError, so the rate limit keeps its flags.
	isNodeError := hasError && statusCode != http.StatusTooManyRequests

	result := &common.RelayResult{
		Reply: &pairingtypes.RelayReply{
			Data:        responseData,
			LatestBlock: latestBlockFromResponse,
			Metadata:    responseMetadata, // Response headers now included
		},
		Finalized:  true,
		StatusCode: statusCode,
		ProviderInfo: common.ProviderInfo{
			ProviderAddress: providerAddress,
			ProviderGroup:   d.groupLabel,
		},
		IsNodeError:             isNodeError,
		UpstreamContentEncoding: upstreamCoding,
	}
	// reading is the batch reply read element by element, when the sender read it so.
	var reading *common.BatchReading
	if unpaired != nil {
		markUnpairedReply(result, unpaired)
	} else if hasError {
		rows := specRowsRequestOf(d.chainID, apiInterfaceOfMessage(chainMessage), chainMessage)
		classifyJSONRPCNodeErrorWithSpecRows(result, d.chainScope(), rows, statusCode, responseData, errorMessage)
		// A batch reply is read element by element, and its worst element is the attempt's kind
		// (rulebook Part I R-O; MAG-5248 item 8): the rows above read only the elements' joined text.
		if !uriGET {
			reading = fileBatchReplyByElements(result, chainMessage, d.chainScope(), rows, statusCode, requestData, responseData)
		}
		// CometBFT answers a client's Tendermint GET with the JSON-RPC error a POST gets inside a
		// 200, under a 500 (uriServerErrorIsNodeReply kept it as the node's reply). Its session is
		// scored by that verdict, as the same answer inside a 200 is, not by the status
		// (shouldFailSessionForResult): a verdict that excuses the endpoint does not fail the session,
		// and one that blames it, or that no row reads, still does. Another 5xx keeps its status's
		// reading, as a REST body under one does.
		if uriGET && statusCode == http.StatusInternalServerError {
			result.IsChainClaimedServerError = true
		}
		answerFailedABCIQuery(result, chainMessage, statusCode, responseData, errorMessage)
		// A redirect is unknown whatever a row made of its body (rulebook R-A; Part I, the unknown
		// row): asked of another provider, never scored, and served as it came only when every
		// provider failed (R-K). The 502 and the strike it got before were a reply no node sent.
		if redirect {
			result.ApplyRouterErrorClassification(common.RouterErrorNodeUnrecognizedError)
		}
	} else if answeredNotifications {
		result.MarkEmptyReplyAnswered()
	} else {
		// The results manager asks the same question of the same bytes, and a block reply is
		// megabytes: it takes this answer instead of reading the reply again (MAG-5810).
		result.MarkReplyCheckedClean()
	}
	// A batch with an element that is not an answer carries router-identified-node-error and is never
	// cached, under either value of --batch-node-error-on-any (MAG-5061 item 3; Part I R-O and the
	// header's row: "on a composite, when any element is not C1"). Read after the reading above, which
	// can make the batch an answer: a write batch with an accepted element, or a batch whose failed
	// elements are all an abci_query's application error. A batch the sender files as a node error
	// carries both through IsNodeError, and a 429 is no node's answer.
	if hasFailedBatchElement && !result.IsNodeError && statusCode != http.StatusTooManyRequests {
		if reading == nil {
			// --batch-node-error-on-any=false: a success masked the failed element, so the reply was
			// not read element by element above.
			reading, _ = readJSONRPCBatchReply(chainMessage, d.chainScope(), specRowsRequestOf(d.chainID, apiInterfaceOfMessage(chainMessage), chainMessage), statusCode, requestData, responseData)
		}
		markFailedBatchElement(result, reading)
	}

	return result, nil
}

// markFailedBatchElement marks a batch reply that the sender did not file as a node error, though its
// chain's rule found a failed element in it (chainlib.CheckBatchResponse). reading is the reply read
// element by element, each as the sender reads one reply forwarded alone (readJSONRPCBatchReply), or
// nil when the reply is not a 2xx batch array answering a batch: then the chain's rule decides alone.
//
//   - An element the reading finds is not an answer (reading.Worst) sets HasFailedBatchElement: the
//     batch carries router-identified-node-error and is never cached (MAG-5061 item 3).
//   - When the reading finds every element an answer, each failed element is one when read alone: a
//     Tendermint abci_query whose result.response.code is not 0 (Part I's Tendermint RPC line; Part IV
//     Appendix F row F2), as answerFailedABCIQuery reads one reply. The batch carries no header, as
//     such an abci_query does not, and it is never cached, since the application's state moves.
func markFailedBatchElement(result *common.RelayResult, reading *common.BatchReading) {
	if reading != nil && reading.Worst == nil {
		result.NeverCached = true
		return
	}
	result.HasFailedBatchElement = true
}

// noJSONRPCReplyText is the text of the error the JSON-RPC sender files NODE_MALFORMED_REPLY.
const noJSONRPCReplyText = "the node's reply holds no JSON-RPC reply to the request"

// errBatchReplyNotTheBatchs is a 2xx batch reply whose element count or ids do not match the batch the
// router sent (common.JSONRPCBatchReplyMismatch), which the JSON-RPC sender files
// NODE_MALFORMED_REPLY: a read's reply is kept as the node's (markUnpairedReply), a write copy's
// fails the attempt. A write batch answered by one error element for the whole batch
// (writeBatchRefusedWhole) is no such reply: it is the node's error reply.
var errBatchReplyNotTheBatchs = errors.New(noJSONRPCReplyText)

// markUnpairedReply files a read's 2xx reply that does not pair with the ids the router sent (Part I
// §1, C5; MAG-5279), or a read batch's 2xx that is not the batch's shape (errBatchReplyNotTheBatchs;
// rulebook Part I R-O, C5): the provider's fault, NODE_MALFORMED_REPLY, whatever its elements say. The
// reply stays the node's, to serve when no provider answers (Part IV §3.7; R-A, R-K; Avi 2026-12-15,
// 956-8). Only the sender holds the ids and the batch it sent, so the results manager takes this
// verdict instead of reading the reply's bytes (common.RelayResult.UnpairedReply). The strike is the
// node-error arm's: held when the reply carries the node's own error object, as any read's error
// document is (heldReadFault), and counted at once when it carries none. A write's copy so answered
// fails its attempt under the same code (routersession.ErrReplyIDMismatch, errBatchReplyNotTheBatchs).
func markUnpairedReply(result *common.RelayResult, mismatch error) {
	result.IsNodeError = true
	result.UnpairedReply = mismatch
	result.ApplyRouterErrorClassification(common.RouterErrorNodeMalformedReply)
}

// writeBatchRefusedWhole reports whether body, a node's 2xx reply to the batch sent, is the node
// refusing a whole write batch (common.JSONRPCBatchRefusedWhole): one error element for the batch,
// as geth answers a batch over its limit before running any call in it. chainMessage is a write when
// its api is stateful, the category writes are routed by. The sender reads such a reply as the node's
// error reply, as main does (MAG-5248, 956-13): geth runs no call in a batch it refuses so, so the
// reply is no provider fault. It is read as any failed write batch's reply is
// (fileBatchReplyByElements), by its text, which no row reads for geth's: unknown, counted against no
// provider, and the client gets the node's reply. A read batch's such reply stays a mismatch
// (markUnpairedReply): NODE_MALFORMED_REPLY, held as a read's error document is, and the client
// gets the node's reply when no provider answers.
func writeBatchRefusedWhole(chainMessage chainlib.ChainMessage, sent, body []byte) bool {
	if chainMessage == nil || chainMessage.GetApi() == nil ||
		chainMessage.GetApi().Category.Stateful != common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		return false
	}
	return common.JSONRPCBatchRefusedWhole(sent, body)
}

// answerFailedABCIQuery serves a Tendermint abci_query whose result.response.code is not 0 as the
// answer it is (rulebook Part IV, Appendix F row F2; MAG-5248 item 10), after the rows have read it:
// the application's no is an answer (C1), not the node failing, unless a chain row marks it not found
// or behind (the data-scope verdict), which keeps it a node error that another provider is asked for.
// The answer is never cached, since the application's state moves, and its reply is recorded as
// checked, so the results manager takes it as the answer the sender read it as. A failure inside a
// non-2xx, or any other error of the reply, keeps its verdict.
func answerFailedABCIQuery(result *common.RelayResult, chainMessage chainlib.ChainMessage, statusCode int, responseData []byte, errorMessage string) {
	tendermintMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
	if !ok || statusCode < 200 || statusCode >= 300 || result.IsDataScope {
		return
	}
	if message, failed := rpcInterfaceMessages.ABCIQueryFailure(tendermintMessage.Method, responseData); !failed || message != errorMessage {
		return
	}
	result.IsNodeError = false
	result.ApplyRouterErrorClassification(nil)
	result.NeverCached = true
	result.MarkReplyCheckedClean()
}

// tendermintURIRequestURL is the URL a client's Tendermint GET goes to: the client's path under the
// node url's own path, and the client's query after the node url's own query, which goes as
// configured, as every request a node url carries is joined (NodeUrl.RequestURL, MAG-5699). A node
// url can name its key in its path or its query, and the JSON-RPC POST goes to the node url as
// configured, so the GET keeps both (MAG-5267). uri is the client's path and query without the
// leading "/" (URIRequest), its dot segments already resolved by the parser.
func tendermintURIRequestURL(nodeURL *common.NodeUrl, uri string) (string, error) {
	return nodeURL.RequestURL(uri)
}

// uriServerErrorIsNodeReply reports whether a 5xx that answered a client's Tendermint GET is the
// node's own reply, to be read by its body. CometBFT answers a URI request that fails with a 500 and
// the JSON-RPC error that a JSON-RPC POST gets with a 200 (rpc/jsonrpc/server/http_uri_handler.go):
// the status adds nothing the body does not say. The rule is REST's, ServerErrorIsNodeReply: the
// body is JSON, and the registry does not mark the status as one that may come from a gateway that
// had already sent the request on, as it marks a 502, a 504 and a status it does not list. On top of
// it, the body must be a JSON-RPC error, its error member an object. An empty, HTML or text body, or
// JSON that is not a JSON-RPC error, stays a failure in front of the node (MAG-5267).
func uriServerErrorIsNodeReply(statusCode int, body []byte) bool {
	return rpcInterfaceMessages.ServerErrorIsNodeReply(statusCode, body) && gjson.GetBytes(body, "error").IsObject()
}

// classifyJSONRPCNodeError stamps the registry's verdict on a JSON-RPC or Tendermint reply that
// CheckResponseError judged a node error. statusCode is the reply's HTTP status, responseData its
// body, and errorMessage the text CheckResponseError found. The live sender and both cache tiers
// (classifyCachedNodeError) call it, so a node error gets the same verdict from either source.
func classifyJSONRPCNodeError(result *common.RelayResult, scope common.ChainScope, statusCode int, responseData []byte, errorMessage string) {
	classifyJSONRPCNodeErrorWithSpecRows(result, scope, specRowsRequest{}, statusCode, responseData, errorMessage)
}

// specRowsRequest is what the spec rows need to know about the request a reply answers (MAG-5609):
// the chain, whose policy says whether they act, and the api and whether it is a write. The zero
// value is a request no spec row acts on.
type specRowsRequest struct {
	chainID      string
	apiInterface string
	ctx          common.ReplyContext
}

// apiInterfaceOfMessage is the interface of chainMessage's collection, jsonrpc when it names none: the
// JSON-RPC sender serves jsonrpc and tendermintrpc.
func apiInterfaceOfMessage(chainMessage chainlib.ChainMessage) string {
	if chainMessage != nil {
		if collection := chainMessage.GetApiCollection(); collection != nil && collection.CollectionData.ApiInterface != "" {
			return collection.CollectionData.ApiInterface
		}
	}
	return spectypes.APIInterfaceJsonRPC
}

// specRowsRequestOf is the request facts of chainMessage on chainID's apiInterface.
func specRowsRequestOf(chainID, apiInterface string, chainMessage chainlib.ChainMessage) specRowsRequest {
	request := specRowsRequest{chainID: chainID, apiInterface: apiInterface}
	if chainMessage == nil || chainMessage.GetApi() == nil {
		return request
	}
	verb := ""
	if collection := chainMessage.GetApiCollection(); collection != nil {
		verb = collection.CollectionData.Type
	}
	restMessage, isREST := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	request.ctx = common.ReplyContext{
		Method:   common.ErrorRowMethod(apiInterface, verb, chainMessage.GetApi().Name),
		IsWrite:  chainMessage.GetApi().Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS,
		RESTRead: isREST && restMessage.IsRead(),
	}
	return request
}

// actOnSpecRows gives result the flags of the verdict the chain's spec rows give its reply, where the
// switch lets them act (common.ChainErrorPolicy.ActingVerdict, MAG-5609). The reply is read through the chain's shapes, as the results manager reads it. Each sender
// calls it where its router rows decided, so a spec row takes the family rows' place in that sender's
// order and what runs after the rows today still runs after it.
func actOnSpecRows(result *common.RelayResult, request specRowsRequest, status int, body []byte, checkerText string) {
	if verdict, acts := specRowsVerdict(request, status, body, checkerText); acts {
		result.ApplyRouterErrorClassification(verdict)
	}
}

// specRowsVerdict is the verdict the chain's spec rows give a reply, and whether they act on it
// (actOnSpecRows).
func specRowsVerdict(request specRowsRequest, status int, body []byte, checkerText string) (*common.RouterError, bool) {
	policy := common.ChainErrorPolicyOf(request.chainID)
	if !policy.ActsOn(request.ctx.IsWrite) {
		return nil, false
	}
	records := chainlib.RecordsFromReply(policy.Section(), request.apiInterface, request.ctx.Method, status, body, checkerText)
	if len(records) == 0 {
		return nil, false
	}
	ctx := request.ctx
	ctx.Body = body
	verdict, acts := policy.ActingVerdict(common.ChainScopeOf(request.chainID), records[0], ctx)
	if !acts {
		return nil, false
	}
	return verdict.Classified(), true
}

// classifyJSONRPCNodeErrorWithSpecRows is classifyJSONRPCNodeError with the chain's spec rows in the
// family rows' place where the switch lets them act: the body's verdict, then the batch's rate limit,
// then the MAG-1870 status pass, which may make a non-2xx terminal and takes nothing else from the
// status.
func classifyJSONRPCNodeErrorWithSpecRows(result *common.RelayResult, scope common.ChainScope, request specRowsRequest, statusCode int, responseData []byte, errorMessage string) {
	// JSON-RPC node errors come back as HTTP 200 with the real code inside
	// error.code. Prefer the body code over the HTTP status so registry
	// code-based matchers (e.g. -32700, -32602) fire.
	errorCode := statusCode
	if jsonrpcCode := common.ExtractJSONRPCErrorCode(responseData); jsonrpcCode != 0 {
		errorCode = jsonrpcCode
	}
	// MAG-1666 — HTTP status digits must reach the classifier.
	// When the upstream returned a non-2xx HTTP status, prepend the
	// status to the classifier message so HTTPStatusContains(N) rules
	// (error_classifier.go::httpStatusMessageMappings) can fire. The
	// body's JSON-RPC code still wins via CodeEquals priority — those
	// matchers run before any message-based matcher — so a meaningful
	// JSON-RPC code like -32601 continues to classify the same way.
	// The prefix only changes the verdict for HTTP 4xx/5xx responses
	// that carry a JSON-RPC body with a generic/vendor code where the
	// HTTP status is the authoritative signal.
	classifierMessage := errorMessage
	if statusCode < 200 || statusCode >= 300 {
		classifierMessage = fmt.Sprintf("HTTP %d: %s", statusCode, errorMessage)
	}
	// The rows' verdict, read in the chapter's order (common.JSONRPCReplyVerdict, MAG-5248): 401, 402
	// and 403 refuse the router whatever the body; a reply no row reads is decided by its status, or
	// under a 2xx is unknown, asked of another provider and not counted against this one.
	verdict := common.ClassifyErrorIn(nil, scope, common.TransportJsonRPC, errorCode, classifierMessage)
	result.ApplyRouterErrorClassification(common.JSONRPCReplyVerdict(verdict, statusCode))
	// A block fetched by number or hash supplies its own transactions, so a nonce rejection while
	// replaying it is the node's state, not the request (common.BlockTraceReplayVerdict, MAG-6020).
	// The chain's acting spec rows below keep their authority over the final verdict.
	if replay := common.BlockTraceReplayVerdict(scope, request.ctx.Method, statusCode, errorCode, errorMessage); replay != nil {
		result.ApplyRouterErrorClassification(replay)
	}
	actOnSpecRows(result, request, statusCode, responseData, errorMessage)
	// A batch reply carries no one code: the rows above read its elements' joined messages under the
	// batch's status. When every element is a rate limit by its own code and message, so is the batch
	// (common.JSONRPCBatchRateLimit, MAG-5487): it is held off and asked of another provider.
	if verdict := common.JSONRPCBatchRateLimit(scope.Family, spectypes.APIInterfaceJsonRPC, statusCode, responseData); verdict != nil && !common.RESTStatusRefusesRouter(statusCode) {
		result.ApplyRouterErrorClassification(verdict)
	}

	// MAG-1870 — a second pass over a non-2xx, with the status for a code, may make the reply
	// terminal: the pass above reads code rows before text rows, so a retryable code row (-32603
	// NODE_INTERNAL_ERROR) hid a terminal text row in the same body. The pass only escalates, never
	// demotes, and only IsNonRetryable: since MAG-5248 item 6 no JSON-RPC status row is terminal, so
	// only a body's text can make it so. The statusCode != errorCode guard skips the pass for a bare
	// body, which the pass above already read with the status for a code.
	//
	// It takes nothing else from the status. The verdict above already carries the status where the
	// status decides (common.JSONRPCReplyVerdict, MAG-5248): a 401, 402 or 403 whatever the body, so
	// this pass skips them, and a reply whose body no row reads, by the status rows. A body a row reads
	// keeps that row's flags, whatever the status (rulebook Part I, "Which decides the class": "when
	// the body is a well-formed error of the interface, its code and message decide, through a row of
	// the table, whatever the HTTP status"; the C3 row: "a 4xx no row recognises"). Until MAG-5248
	// round 5 this pass also copied the status's node-capability flag on top of a row's verdict, so a
	// 400, 409 or 422 whose body a row reads as the node's fault (-32603) was both the node's
	// capability and its fault: it ended a method the spec does not list on the first provider, and the
	// availability gate excused it as an answer. MAG-2771 had added the copy to keep a 401, 404 or 405
	// with a blaming body code out of the score; a 401 stays out as a refusal, by its status, and a 404
	// or a 405 whose body a row reads now follows the row.
	if !result.IsNonRetryable && (statusCode < 200 || statusCode >= 300) && !common.RESTStatusRefusesRouter(statusCode) && statusCode != errorCode {
		result.IsNonRetryable = common.ClassifyNodeErrorForRetryIn(scope, common.TransportJsonRPC, statusCode, classifierMessage).IsNonRetryable
	}
}

// sendRESTRelay handles REST API requests (Phase 4 corrected implementation)
func (d *DirectRPCRelaySender) sendRESTRelay(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	attemptBudget time.Duration,
) (*common.RelayResult, error) {
	// Use NodeUrl.LowerContextTimeoutWithDuration for per-endpoint timeout overrides
	nodeUrl := d.directConnection.GetNodeUrl()
	requestCtx, cancel := nodeUrl.LowerContextTimeoutWithDuration(ctx, attemptBudget)
	defer cancel()

	// Get RPC message
	rpcMessage := chainMessage.GetRPCMessage()

	restMessage, ok := rpcMessage.(*rpcInterfaceMessages.RestMessage)
	if !ok {
		return nil, fmt.Errorf("expected RestMessage for REST API, got %T", rpcMessage)
	}

	// REST path (including query string) is stored on the message.
	restPath := restMessage.Path
	restBody := restMessage.Msg

	// Get API collection
	apiCollection := chainMessage.GetApiCollection()

	// HTTP method from parser (already validated)
	httpMethod := apiCollection.CollectionData.Type
	if httpMethod == "" {
		return nil, fmt.Errorf("HTTP method not set by REST parser")
	}
	// A method that carries no body sends none, whatever the message holds: some nodes refuse a
	// GET that carries one. Only POST, PUT and PATCH bodies go out.
	if !chainlib.RestMethodCarriesBody(httpMethod) {
		restBody = nil
	}

	// Extract headers as Metadata (preserves delete semantics)
	headers := restMessage.GetHeaders()

	// The client's path goes under the node url's own path and its query after the node url's own,
	// with the node url's parameters, auth-query included, as configured (MAG-5699). DoHTTPRequest
	// adds the auth-query itself.
	fullURL, err := nodeUrl.RequestURL(restPath)
	if err != nil {
		return nil, fmt.Errorf("failed to build REST URL: %w", err)
	}

	// Type-assert to HTTP doer
	httpDoer, ok := d.directConnection.(routersession.HTTPDirectRPCDoer)
	if !ok {
		return nil, fmt.Errorf("connection doesn't support REST (HTTP)")
	}

	// Send request
	requestCtx, span := tracing.StartClientSpan(requestCtx, tracing.SpanSendRESTRelay)
	defer span.End()
	tracing.RecordHTTPRequest(span, httpMethod, fullURL, d.logName())
	headers = tracing.InjectHTTP(requestCtx, headers)

	// A read follows a redirect to the configured url's own site only, a read of a method other than
	// GET or HEAD a 307 or 308 only; a write or a broadcast its own site's 307 or 308 only, sent again
	// unchanged (rulebook Part V row 11, MAG-5254; routersession.RedirectsSameSite and
	// RedirectsSameSiteResend).
	redirects := routersession.RESTRedirects(restMessage.IsRead())
	call := beginProviderCall(requestCtx)
	response, err := httpDoer.DoHTTPRequest(requestCtx, routersession.HTTPRequestParams{
		Method:      httpMethod,
		URL:         fullURL,
		Body:        restBody, // As-is for a body method; nil for every other method (above)
		Headers:     headers,  // Use Metadata (preserves delete semantics)
		ContentType: common.JSONContentType,
		Redirects:   redirects,
	})
	latency := call.end()
	tracing.RecordHTTPResponse(span, response)

	// Handle transport errors
	if err != nil {
		tracing.RecordError(span, d.namedError(err))
		return nil, classifyAndWrap(err, d.chainFamily, common.TransportREST)
	}

	// A redirect the policy did not follow got no answer (rulebook Part V row 11, MAG-5254): one to
	// another site, an https to http one, one past ten hops, and a 301, 302 or 303 to a read of a
	// method other than GET or HEAD, to a write or to a broadcast. Nothing of it, the place it points
	// to or its body, reaches the client: when every provider answers so, the client gets the
	// router's own 502 sentence. The fault is the url's (NODE_URL_REFUSED), and a read fault counts
	// against a provider only once another provider answered the same request (readFaultHolder). A
	// write's or a broadcast's strike counts at once, and a write's copy that ends so may have run
	// (unclearWriteOutcomeFor, MAG-6236).
	if routersession.RedirectOrInformational(response.StatusCode) {
		return nil, common.NewRouterErrorWrapping(common.RouterErrorNodeURLRefused, routersession.ErrRedirectNotFollowed)
	}

	// A node's answer under any status but a 2xx is decoded from its Content-Encoding before anything
	// reads it (routersession.HTTPDirectRPCResponse.DecodeAnswer, rulebook Part I R-A): every reading
	// below, the claim and the write rules included, reads the node's text, and the reply carries it
	// decoded, without the Content-Encoding (MAG-6466). An answer the router cannot decode
	// is not read, as one in a lone gzip that inflates past the bound is not: another provider is
	// asked. An answer the relay fails on by its status (answerFailsOnItsStatus) is the exception: it
	// goes on as it came, and the failed-relay path does not forward a body it cannot read.
	upstreamCoding, undecodable := response.DecodeAnswer()
	if undecodable != nil && !answerFailsOnItsStatus(response.StatusCode) {
		return nil, classifyAndWrap(fmt.Errorf("failed reading response: %w", undecodable), d.chainFamily, common.TransportREST)
	}

	// Transport-level malformed detection for REST 2xx responses. Unlike
	// JSON-RPC, REST endpoints can legitimately return non-JSON content
	// (plain text, binary), so we gate on "body opens with `{` or `[`"
	// before invoking json.Valid — a body that looks like JSON but isn't
	// parseable is treated as a transport failure (truncated bytes or
	// corrupted upstream encoder).
	if response.StatusCode >= 200 && response.StatusCode < 300 && looksLikeJSONOpening(response.Body) && !json.Valid(response.Body) {
		utils.FormatDebug("direct REST response opens as JSON but is not valid",
			utils.LogAttr("endpoint", d.logName()),
			utils.LogAttr("status_code", response.StatusCode),
			utils.LogAttr("response_size", len(response.Body)),
		)
		return nil, classifyAndWrap(
			fmt.Errorf("malformed REST response: body is not valid JSON"),
			d.chainFamily, common.TransportREST,
		)
	}

	// Let the chain message parse domain-specific REST errors (e.g. Cosmos tx errors on HTTP 200)
	// and say whether the status is a success at all. A failed answer was decoded above, so the rows
	// read the node's text.
	hasError, errorMessage := chainMessage.CheckResponseError(response.Body, response.StatusCode)
	if hasError && errorMessage != "" {
		utils.FormatDebug("REST response contains error",
			utils.LogAttr("endpoint", d.logName()),
			// A node can echo a write's signed bytes (MAG-5256).
			utils.LogAttr("error", chainlib.RedactSignedBytesForLog(chainMessage, errorMessage)),
		)
	}

	// The transport-level flag follows CheckResponseError, so this and the relay processor's
	// node-error list cannot disagree: any status outside 2xx is a node error. Two carve-outs
	// keep their old meaning: a 429 is capacity (the registry's rate-limit row and the hold-off
	// own it, and the flag stays false so the availability gate reads the carve-out), and a 2xx
	// carrying an application error in its body (a Cosmos tx_response.code) is a
	// request/application error, not a node error at the transport level.
	//
	// A 2xx that is the node refusing the broadcast transaction the request sent (Tron's, MAG-5323;
	// a Cosmos tx_response.code, MAG-5451) is a node error, as on JSON-RPC and gRPC: the reply says
	// the node answered with an error, and it is no proof the endpoint is healthy.
	//
	// A 2xx that is java-tron's servlet-error shape (restMessage.IsTronServletError, MAG-5449) is
	// a node error at the transport level too: unlike the Cosmos carve-out for a read, it is never
	// the chain's answer about anything, on a read or a write, so the broadcast waits for a sibling
	// and the reply never reaches the cache (tryCacheWriteResolved's node-error gate).
	//
	// A 2xx that is not the node's answer to a write (restMessage.IsNotTheNodesWriteAnswer) is a node
	// error too: an HTML page (MAG-3971), or a body that is not JSON, an empty or plain-text one
	// included, where the chain's list reads only JSON (MAG-6260). It is not the node's answer at all,
	// and must not count as proof the endpoint served: the broadcast waits for a sibling, and the
	// write's outcome reads the copy as one that may have run. So is a 2xx that is not the node's
	// answer to a read: an HTML page, or a body that is not JSON where the chain's list reads only
	// JSON (restMessage.IsNotTheNodesAnswer, MAG-5254). Another provider is asked.
	notTheNodesAnswer := restMessage.IsNotTheNodesAnswer(response.Body, response.StatusCode)
	var isNodeError bool
	switch {
	case response.StatusCode == 429:
		isNodeError = false
	case response.StatusCode == 0 || (response.StatusCode >= 200 && response.StatusCode < 300):
		isNodeError = hasError && (restMessage.RefusesTransaction(response.Body) || restMessage.IsTronServletError(response.Body) ||
			restMessage.IsNotTheNodesWriteAnswer(response.Body, response.StatusCode) || notTheNodesAnswer)
	default:
		isNodeError = hasError
	}

	// Convert response headers to metadata
	responseMetadata := convertHTTPHeadersToMetadata(response.Headers)

	// Build result (include body even for 4xx/5xx!)
	providerAddress := d.upstreamName()

	result := &common.RelayResult{
		Reply: &pairingtypes.RelayReply{
			Data:     response.Body,    // Include body even for errors!
			Metadata: responseMetadata, // Include headers
		},
		Finalized:  true,
		StatusCode: response.StatusCode,
		ProviderInfo: common.ProviderInfo{
			ProviderAddress: providerAddress,
			ProviderGroup:   d.groupLabel,
		},
		IsNodeError:             isNodeError, // Correct transport-level classification
		UpstreamContentEncoding: upstreamCoding,
	}
	if hasError {
		if !restMessage.IsRead() {
			result.ApplyNodeErrorClassificationForInterface(d.chainFamily, spectypes.APIInterfaceRest, response.StatusCode, errorMessage)
		} else {
			// A read's reply is read in the chapter's order on top of the rows (common.RESTReadVerdict,
			// MAG-5254): the status decides a 401, 402 or 403, a bare 409 or any other bare 4xx cannot
			// be served here, and a reply no row reads is tried elsewhere unblamed.
			rowsVerdict := common.ClassifyReply(d.chainFamily, spectypes.APIInterfaceRest, response.StatusCode, errorMessage)
			result.ApplyRouterErrorClassification(common.RESTReadVerdict(rowsVerdict, response.StatusCode, notTheNodesAnswer))
		}
		actOnSpecRows(result, specRowsRequestOf(d.chainID, spectypes.APIInterfaceRest, chainMessage), response.StatusCode, response.Body, errorMessage)
		// A JSON 500 whose verdict excuses the endpoint, or a 5xx no status row names whose body the
		// chain's own row reads, is the node's answer, filed by that verdict: the relay path serves it
		// rather than taking the status as a transport failure (common.ChainClaimsServerErrorReply).
		// The claim reads the decoded body, as the verdict does. A body the router could not
		// decode is no JSON so read, and stays a failure.
		if common.ChainClaimsServerErrorReply(d.chainFamily, response.StatusCode, response.Body, errorMessage) {
			result.IsOwnVerdict = true
			result.IsChainClaimedServerError = true
		}
	}

	utils.FormatTrace("REST request completed",
		utils.LogAttr("method", httpMethod),
		utils.LogAttr("status", response.StatusCode),
		utils.LogAttr("response_size", len(response.Body)),
		utils.LogAttr("latency", latency),
		utils.LogAttr("is_node_error", isNodeError),
	)

	return result, nil
}

// sendGraphQLRelay posts a GraphQL document to the endpoint's base URL.
//
// Every operation shares that one URL, so the body is the request: it is sent exactly as the
// caller wrote it. What counts as a node error is decided by GraphQLMessage.CheckResponseError,
// since GraphQL reports most failures inside a 200. A read's error is filed by GraphQL's own rows
// (MAG-5121); a write's by the shared REST rows, until MAG-5122.
func (d *DirectRPCRelaySender) sendGraphQLRelay(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	attemptBudget time.Duration,
) (*common.RelayResult, error) {
	nodeUrl := d.directConnection.GetNodeUrl()
	requestCtx, cancel := nodeUrl.LowerContextTimeoutWithDuration(ctx, attemptBudget)
	defer cancel()

	rpcMessage := chainMessage.GetRPCMessage()
	graphqlMessage, ok := rpcMessage.(*rpcInterfaceMessages.GraphQLMessage)
	if !ok {
		return nil, fmt.Errorf("expected GraphQLMessage for GraphQL API, got %T", rpcMessage)
	}

	httpDoer, ok := d.directConnection.(routersession.HTTPDirectRPCDoer)
	if !ok {
		return nil, fmt.Errorf("connection doesn't support GraphQL (HTTP)")
	}

	httpParams := routersession.HTTPRequestParams{
		Method:      "POST",
		URL:         nodeUrl.Url,
		Body:        graphqlMessage.Msg,
		Headers:     graphqlMessage.GetHeaders(), // Preserves duplicates, empty value = delete
		ContentType: common.JSONContentType,
	}

	requestCtx, span := tracing.StartClientSpan(requestCtx, tracing.SpanSendGraphQLRelay)
	defer span.End()
	tracing.RecordHTTPRequest(span, httpParams.Method, httpParams.URL, d.logName())
	httpParams.Headers = tracing.InjectHTTP(requestCtx, httpParams.Headers)

	call := beginProviderCall(requestCtx)
	response, err := httpDoer.DoHTTPRequest(requestCtx, httpParams)
	latency := call.end()
	tracing.RecordHTTPResponse(span, response)

	if err != nil {
		tracing.RecordError(span, d.namedError(err))
		return nil, classifyAndWrap(err, d.chainFamily, common.TransportREST)
	}

	// A node's answer under any status but a 2xx is decoded from its Content-Encoding before anything
	// reads it, and an answer the router cannot decode is not read unless the relay fails on its
	// status, as on REST (MAG-6466).
	upstreamCoding, undecodable := response.DecodeAnswer()
	if undecodable != nil && !answerFailsOnItsStatus(response.StatusCode) {
		return nil, classifyAndWrap(fmt.Errorf("failed reading response: %w", undecodable), d.chainFamily, common.TransportREST)
	}

	// Every GraphQL reply is a JSON document, errors included. A 2xx body that starts like one
	// and does not parse was cut on the way: a dropped connection, a transport failure, as on
	// JSON-RPC. A body that does not start like JSON at all (an HTML or text page) is a whole
	// reply from whatever answered: on a read it goes on as this provider's reply, which the
	// verdict blames as a bad gateway and the client gets as is when no provider answers
	// (MAG-5121). A write keeps the transport failure, which tells the broadcast that it may
	// have run (MAG-5122).
	if response.StatusCode >= 200 && response.StatusCode < 300 && len(response.Body) > 0 &&
		(graphqlMessage.IsMutation() || looksLikeJSONOpening(response.Body)) && !json.Valid(response.Body) {
		utils.FormatDebug("direct GraphQL response is not valid JSON",
			utils.LogAttr("endpoint", d.logName()),
			utils.LogAttr("status_code", response.StatusCode),
			utils.LogAttr("response_size", len(response.Body)),
		)
		return nil, classifyAndWrap(
			fmt.Errorf("malformed GraphQL response: body is not valid JSON"),
			d.chainFamily, common.TransportREST,
		)
	}

	// One reading of the body for both the verdict and the status the registry files it under: a
	// read's reply can be megabytes. chainMessage.CheckResponseError is this same method. A failed
	// answer was decoded above, so this reads the node's text.
	hasError, errorMessage, classificationStatus, ownClassification := graphqlMessage.ReplyVerdict(response.Body, response.StatusCode)
	if hasError && errorMessage != "" {
		utils.FormatDebug("GraphQL response contains error",
			utils.LogAttr("endpoint", d.logName()),
			utils.LogAttr("error", rpcInterfaceMessages.RedactGraphQLSignedBytes(errorMessage)),
		)
	}

	// As on REST, a 429 is capacity rather than a node error at the transport level: the
	// registry's rate-limit row and the hold-off own it. An in-body RESOURCE_EXHAUSTED stays a
	// node error and reaches the same handling through IsRateLimited, as a JSON-RPC body's
	// rate limit does.
	isNodeError := hasError && response.StatusCode != 429

	providerAddress := d.upstreamName()

	result := &common.RelayResult{
		// No block is read out of the reply (MAG-4373). A GraphQL caller names the fields of its
		// own reply, so the path a tip directive reads holds whatever the caller aliased onto it,
		// and on Sui the tip field (serviceConfig) is an ordinary query field anyone may select:
		// `last { sequenceNumber: networkTotalTransactions }` answers 6.2 billion against a tip of
		// ~334 million. Harvested as this endpoint's tip, one such query set its stored tip and
		// its HighestBlockSeen, which nothing lowers, so head-stall detection could no longer flag
		// the endpoint until restart. A GraphQL endpoint's tip comes from its tracker's poll only,
		// which parses the reply to its own request (EndpointPoller.FetchLatestBlockNum); the relay
		// path stamps that observed tip onto this reply instead (site B, sendRelayToDirectEndpoints).
		Reply: &pairingtypes.RelayReply{
			Data:     response.Body,
			Metadata: convertHTTPHeadersToMetadata(response.Headers),
		},
		Finalized:  true,
		StatusCode: response.StatusCode,
		ProviderInfo: common.ProviderInfo{
			ProviderAddress: providerAddress,
			ProviderGroup:   d.groupLabel,
		},
		IsNodeError:             isNodeError,
		UpstreamContentEncoding: upstreamCoding,
		// A Sui transaction looked up by its digest and answered null (MAG-5121 P6, R23).
		IsNotFoundAnswer: hasError && graphqlMessage.ReplyIsNotFound(response.Body, response.StatusCode),
	}
	switch {
	case ownClassification != nil:
		// Preserve the body verdict from GraphQL's read or chain write rows even under a 5xx, and serve
		// the reply as the node's: a failed answer in a content coding was decoded above, so the reply
		// carries the node's text. An answer the router could not decode keeps the verdict
		// but is never served as the node's reply: it is still in its coding, so the 5xx stays a
		// failure, which the failed-relay path does not forward (MAG-6466).
		result.ApplyRouterErrorClassification(ownClassification)
		result.IsOwnVerdict = undecodable == nil
	case hasError:
		// A write without chain rows is still filed by the shared rows under the status its verdict
		// stands for (a caller's error as a 400), until the write verdicts land (MAG-5122).
		result.ApplyNodeErrorClassificationForInterface(d.chainFamily, spectypes.APIInterfaceGraphQL, classificationStatus, errorMessage)
		actOnSpecRows(result, specRowsRequestOf(d.chainID, spectypes.APIInterfaceGraphQL, chainMessage), response.StatusCode, response.Body, errorMessage)
	}

	utils.FormatTrace("GraphQL request completed",
		utils.LogAttr("method", chainMessage.GetApi().Name),
		utils.LogAttr("status", response.StatusCode),
		utils.LogAttr("response_size", len(response.Body)),
		utils.LogAttr("latency", latency),
		utils.LogAttr("is_node_error", isNodeError),
	)

	return result, nil
}

// sendGRPCRelay handles gRPC requests (Phase 6 implementation)
// Supports Cosmos SDK, Solana Geyser, Sui, Aptos, Flow, and other gRPC-based chains
func (d *DirectRPCRelaySender) sendGRPCRelay(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	attemptBudget time.Duration,
) (*common.RelayResult, error) {
	// Apply per-endpoint timeout override
	nodeUrl := d.directConnection.GetNodeUrl()
	requestCtx, cancel := nodeUrl.LowerContextTimeoutWithDuration(ctx, attemptBudget)
	defer cancel()

	// Get RPC message (contains the gRPC method path and request data)
	rpcMessage := chainMessage.GetRPCMessage()

	// For gRPC, cast to GrpcMessage to access the Msg field
	grpcMessage, ok := rpcMessage.(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return nil, fmt.Errorf("expected GrpcMessage for gRPC API, got %T", rpcMessage)
	}

	// For gRPC, the API name or GrpcMessage.Path contains the full method path
	methodPath := grpcMessage.Path
	if methodPath == "" {
		methodPath = chainMessage.GetApi().Name
	}
	if methodPath == "" {
		return nil, fmt.Errorf("gRPC method path not set")
	}

	// Get request data (can be JSON or binary proto)
	requestData := grpcMessage.Msg

	// Build headers with required gRPC method header
	headers := make(map[string]string)
	headers[routersession.GRPCMethodHeader] = methodPath

	// Add any additional headers from the RPC message
	for _, meta := range grpcMessage.GetHeaders() {
		if meta.Value != "" { // Empty value means delete (not applicable for gRPC)
			headers[meta.Name] = meta.Value
		}
	}

	endpointIdentifier := d.upstreamName()

	utils.FormatTrace("sending direct gRPC request",
		utils.LogAttr("endpoint", d.logName()),
		utils.LogAttr("method", methodPath),
		utils.LogAttr("timeout", attemptBudget),
	)

	// Send gRPC request via DirectRPCConnection
	requestCtx, span := tracing.StartClientSpan(requestCtx, tracing.SpanSendGRPCRelay)
	defer span.End()
	tracing.RecordGRPCRequest(span, methodPath, d.directConnection.GetURL(), d.logName())
	tracing.InjectGRPC(requestCtx, headers)

	call := beginProviderCall(requestCtx)
	response, err := d.directConnection.SendRequest(requestCtx, requestData, headers)
	latency := call.end()
	tracing.RecordGRPCResponse(span, response)

	if err != nil {
		tracing.RecordError(span, d.namedError(err))
		utils.FormatDebug("direct gRPC request failed",
			utils.LogAttr("endpoint", d.logName()),
			utils.LogAttr("method", methodPath),
			utils.LogAttr("error", d.namedError(err).Error()),
			utils.LogAttr("latency", latency),
		)

		// errors.As rather than a bare type assertion: GRPCStatusError now implements
		// Unwrap, so it is meant to be inspected through wrapping. A plain assertion
		// would silently stop matching the moment anything wraps the error on its way
		// here, rerouting node errors into classifyAndWrap with no visible cause.
		var grpcErr *routersession.GRPCStatusError
		isGRPCErr := errors.As(err, &grpcErr)

		if isGRPCErr && response != nil {
			// A gRPC status error that still carried a response body: the node
			// answered, and its answer is an error. Classify it through the same three
			// steps every other node-error path uses — CheckResponseError, StatusCode,
			// ApplyNodeErrorClassification — rather than applying a separate rule here.
			//
			// The success path below runs the same three steps. It is reached only
			// with StatusCode = http.StatusOK, which GrpcMessage.CheckResponseError
			// treats as "no error" except on a BroadcastTx reply that refuses the
			// transaction: the one node error a gRPC OK carries (MAG-5323).
			//
			// This arm previously left StatusCode at its 0 default and derived
			// IsNodeError from `Code >= 13`. Both were wrong, independently:
			//
			//   - StatusCode 0 makes GrpcMessage.CheckResponseError report "no error"
			//     downstream in results_manager.setValidResponse, so any upstream
			//     error (INVALID_ARGUMENT on a malformed tx, NOT_FOUND on an object)
			//     was served to the client as a success and was cacheable (MAG-2549).
			//   - `Code >= 13` additionally left DeadlineExceeded (4) and every other
			//     sub-13 code marked as not-a-node-error, which is what gates the
			//     cache write and the router-identified-node-error header.
			//
			// response.StatusCode is the same value the error carried (handleGRPCError
			// builds both from one errorCode), so this loses nothing.
			hasError, errorMessage := chainMessage.CheckResponseError(response.Data, response.StatusCode)
			// Whether the checker wrote an application's own text, such as a failed contract query's.
			// Read before the fallbacks below: they put the node's own status message here, and that
			// is the node's words whatever it starts with.
			checkerWroteApplicationText := common.IsApplicationText(errorMessage)
			// GrpcMessage.CheckResponseError decides hasError from the status code alone
			// and returns an EMPTY message, except for a failed contract query, whose
			// message is the contract's text. Classifying on "" would reduce the
			// gRPC registry to its three code matchers and silently disable every
			// message-based row it has — "rate limit", "unimplemented", ENHANCE_YOUR_CALM
			// — so a RESOURCE_EXHAUSTED saying "rate limit exceeded" would be scored as
			// an availability failure instead of exempted as healthy-but-busy.
			//
			// grpcErr.Message before err.Error(): the former is the node's own status
			// message, the latter is that message wrapped in our "gRPC error N: "
			// rendering. Feed the classifier the undecorated text — the wrapper adds a
			// literal "rpc error" substring (inside "gRPC error") that several guards
			// key on, and it is our string, not the node's evidence.
			if errorMessage == "" {
				errorMessage = grpcErr.Message
			}
			if errorMessage == "" {
				errorMessage = err.Error()
			}
			result := &common.RelayResult{
				Reply: &pairingtypes.RelayReply{
					Data:     response.Data,                                   // Error response in JSON format
					Metadata: convertHTTPHeadersToMetadata(response.Metadata), // Include metadata even for errors
					Trailers: convertHTTPHeadersToMetadata(response.Trailers),
				},
				Finalized:  true,
				StatusCode: response.StatusCode,
				ProviderInfo: common.ProviderInfo{
					ProviderAddress: endpointIdentifier,
					ProviderGroup:   d.groupLabel,
				},
				IsNodeError: hasError,
			}
			// This branch returns err == nil, so downstream sees a completed relay
			// carrying a node error — same shape as the four body-error paths. It
			// must therefore classify like them: without this, the availability gate
			// in rpcsmartrouter_server.shouldFailSessionForResult had no carve-out to
			// consult on the gRPC status-error path and scored every non-OK status as
			// an availability failure, with no way to exempt a deterministic one.
			//
			// ApplyNodeErrorClassification rather than assigning IsNonRetryable alone:
			// the flags are a set. IsRateLimited is what keeps a busy-but-healthy
			// endpoint (RESOURCE_EXHAUSTED) out of the availability signal, and
			// IsUnsupportedMethod is what gates the zero-CU carve-out — setting only
			// IsNonRetryable is how both ended up classified but never assigned before.
			if hasError {
				result.ApplyNodeErrorClassificationForInterface(d.chainFamily, spectypes.APIInterfaceGrpc, response.StatusCode, errorMessage)
				actOnSpecRows(result, specRowsRequestOf(d.chainID, spectypes.APIInterfaceGrpc, chainMessage), response.StatusCode, response.Data, errorMessage)
				// The wait the node asked for rides on err, which this branch does not return, so the
				// hold-off read 0 and held the endpoint off for its default whatever was asked: a vendor
				// that asked for ten minutes was asked again after about 30 s (MAG-4914).
				result.RetryAfter, _ = common.RetryAfterFrom(err)
				// A rate limit the transport typed (GRPCStatusError.RateLimited) that the registry
				// cannot see: the registry reads a code and a message, not the metadata.
				//   - RESOURCE_EXHAUSTED that asks for a wait (grpc-retry-pushback-ms or retry-after)
				//     is a rate limit whatever its message says (rulebook Part I 1; Part III). Only a
				//     chain's over-limit row would beat it, and no chain has one on gRPC. A row used to
				//     win here, so "limit 500 requests per minute" was read as an HTTP 500: the
				//     endpoint was blamed and the wait never applied (MAG-5488).
				//   - Any other typed rate limit applies only where the registry found nothing; without
				//     it the reply was UNKNOWN_ERROR and scored against the endpoint (MAG-4278 item 5).
				//   - None applies to an application's own text that the checker wrote
				//     (checkerWroteApplicationText), such as a failed contract query's: the transport
				//     typed it from the same words the registry reads, and those words are the
				//     application's, not the node's. A status message the checker did not write is the
				//     node's own, even when it starts like such a text, and keeps its rate limit.
				asksForAWait := grpcErr.Code == uint32(codes.ResourceExhausted) && result.RetryAfter > 0
				if grpcErr.RateLimited() && !checkerWroteApplicationText && (asksForAWait ||
					common.ClassifyReply(d.chainFamily, spectypes.APIInterfaceGrpc, response.StatusCode, errorMessage) == common.RouterErrorUnknown) {
					result.ApplyRouterErrorClassification(common.RouterErrorNodeRateLimited)
				}
				// A copy of the chain's write is read by the chain's own list (MAG-5186), which files
				// some statuses unlike the status table: on Sui, RESOURCE_EXHAUSTED is a throttle with
				// or without a wait, and FAILED_PRECONDITION is a lock conflict the caller caused; on a
				// Cosmos SDK chain, an UNKNOWN that opens with the SDK's codespace and code is a refusal
				// of the transaction (MAG-6471).
				if copyReading, known := grpcMessage.WriteCopy(grpcErr.Code, grpcErr.Message); known && copyReading.Verdict != nil {
					result.ApplyRouterErrorClassification(copyReading.Verdict)
				}
			}
			return result, nil
		}

		return nil, classifyAndWrap(err, d.chainFamily, common.TransportGRPC)
	}

	utils.FormatTrace("direct gRPC request succeeded",
		utils.LogAttr("endpoint", d.logName()),
		utils.LogAttr("method", methodPath),
		utils.LogAttr("latency", latency),
		utils.LogAttr("response_size", len(response.Data)),
	)

	// Check for errors in response using chainMessage. Under gRPC OK that is a BroadcastTx refusing
	// the transaction (MAG-5323), with its message, which the registry's refusal rows classify.
	hasError, errorMessage := chainMessage.CheckResponseError(response.Data, response.StatusCode)
	if hasError {
		utils.FormatDebug("gRPC response contains error",
			utils.LogAttr("endpoint", d.logName()),
			utils.LogAttr("method", methodPath),
			utils.LogAttr("error", errorMessage),
		)
	}

	// Extract the reply's block height (QoS sync tracking). Parsing the binary protobuf reply into
	// JSON needs the method's descriptor and a formatter built from it. The descriptor comes from
	// the connection's cache. For a JSON request it is there, because the send resolved it. A
	// binary request goes out without one (invokeRaw), and relayInnerDirect's streaming check does
	// not wait for it either: it is cached once the warm-up sweep, a JSON request on the same
	// service (the endpoint poller) or the background lookup an earlier relay started has resolved
	// it. Until then, and on a node without working reflection, a binary reply's block is not
	// extracted.
	//
	// The reply is parsed on a copy of the request's message that carries this connection's
	// descriptor (WithParsingData). A request answered by several providers at once shares the
	// message across its relay goroutines, so writing the descriptor onto it here was a data race
	// (MAG-5680).
	var latestBlockFromResponse int64
	if descriptorProvider, ok := d.directConnection.(routersession.GRPCDescriptorProvider); ok {
		if methodDesc := descriptorProvider.GetCachedMethodDescriptor(methodPath); methodDesc != nil {
			parsing := grpcMessage.WithParsingData(methodDesc, createGRPCFormatter(methodDesc))
			latestBlockFromResponse = extractBlockHeightFromGRPCResponse(response.Data, chainMessage, parsing)
		}
	}

	// Build result with response metadata
	providerAddress := d.upstreamName()

	result := &common.RelayResult{
		Reply: &pairingtypes.RelayReply{
			Data:        response.Data,
			LatestBlock: latestBlockFromResponse,
			Metadata:    convertHTTPHeadersToMetadata(response.Metadata), // Include gRPC response metadata
			Trailers:    convertHTTPHeadersToMetadata(response.Trailers),
		},
		Finalized:  true,
		StatusCode: response.StatusCode,
		ProviderInfo: common.ProviderInfo{
			ProviderAddress: providerAddress,
			ProviderGroup:   d.groupLabel,
		},
		IsNodeError: hasError,
	}
	if hasError {
		result.ApplyNodeErrorClassification(d.chainFamily, common.TransportGRPC, response.StatusCode, errorMessage)
		actOnSpecRows(result, specRowsRequestOf(d.chainID, spectypes.APIInterfaceGrpc, chainMessage), response.StatusCode, response.Data, errorMessage)
	}

	return result, nil
}

// grpcMethodIsServerStreaming reports whether methodPath is server-streaming upstream,
// as far as the connection's descriptor can tell; false when it has none.
//
// Only a JSON body waits for the descriptor: the send converts it through that same
// descriptor, so waiting here costs nothing extra. The wait is bounded by the WINDOW, not
// the budget: detached CV relay contexts carry no deadline, and a capability check must
// not consume the whole request.
//
// A binary body goes to the node without a descriptor (MAG-3886), so a stalled or missing
// reflection service must not hold it here either. It uses the cached descriptor and, when
// that is cold, resolves it in the background for the next call. The lookup is shared per
// service and bounded by the node's reflection-timeout, so it always ends.
func grpcMethodIsServerStreaming(
	ctx context.Context,
	resolver routersession.GRPCMethodResolver,
	conn routersession.DirectRPCConnection,
	chainMessage chainlib.ChainMessage,
	methodPath string,
	window time.Duration,
) bool {
	if grpcRelayNeedsDescriptor(chainMessage) {
		checkCtx, cancel := context.WithTimeout(ctx, window)
		defer cancel()
		// Waiting for the node's definition is waiting for the provider.
		call := beginProviderCall(ctx)
		methodDesc, err := resolver.ResolveMethodDescriptor(checkCtx, methodPath)
		call.end()
		return err == nil && methodDesc.IsServerStreaming()
	}
	if methodDesc := cachedGRPCMethodDescriptor(conn, methodPath); methodDesc != nil {
		return methodDesc.IsServerStreaming()
	}
	// The router's own lookup: no request waits on it, so it waits out a failed lookup's hold.
	go func() {
		_, _ = resolver.ResolveMethodDescriptor(routersession.WithBackgroundLookup(context.Background()), methodPath)
	}()
	return false
}

// grpcRelayNeedsDescriptor reports whether a gRPC relay's body is JSON, which the
// connection has to convert through the method's descriptor before it can send it.
// A binary body goes to the node as it is and needs none (MAG-3886).
func grpcRelayNeedsDescriptor(chainMessage chainlib.ChainMessage) bool {
	grpcMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return true
	}
	return routersession.GRPCRequestNeedsDescriptor(grpcMessage.Msg)
}

// cachedGRPCMethodDescriptor returns the connection's cached descriptor for methodPath,
// or nil when it has none, without waiting on a lookup.
func cachedGRPCMethodDescriptor(conn routersession.DirectRPCConnection, methodPath string) *desc.MethodDescriptor {
	provider, ok := conn.(routersession.GRPCDescriptorProvider)
	if !ok {
		return nil
	}
	return provider.GetCachedMethodDescriptor(methodPath)
}

// looksLikeJSONOpening returns true when the first non-whitespace byte of
// data is a JSON structural opener ('{' or '['). Used to skip JSON validity
// checks on REST endpoints that legitimately return non-JSON content (plain
// text, binary) so they don't get false-flagged as malformed.
func looksLikeJSONOpening(data []byte) bool {
	for _, b := range data {
		switch b {
		case ' ', '\t', '\n', '\r':
			continue
		case '{', '[':
			return true
		default:
			return false
		}
	}
	return false
}

// answerFailsOnItsStatus reports whether relayInnerDirect fails a relay on the status of a REST or
// GraphQL answer the router cannot decode: a 429, or a 5xx other than a 501 (failsByStatus there; an
// answer it cannot read is never carried as the node's reply). Such an answer goes on as it came,
// and the failed-relay path reads it as one it cannot decode (routersession.NewHTTPStatusError,
// BodyUndecodable): it is not forwarded, but for a 429's status and Retry-After (MAG-6466).
func answerFailsOnItsStatus(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests ||
		(statusCode >= http.StatusInternalServerError && statusCode != http.StatusNotImplemented)
}

// convertHTTPHeadersToMetadata turns an upstream's response headers (http.Header or gRPC
// metadata, both map[string][]string) into reply metadata, one entry per name with the
// first value. Content-Encoding is the exception: its lines are one list of the codings the
// body is in, in the order they were applied (RFC 9110 5.3, 8.4), so they are joined, and a
// body sent under two lines is not forwarded naming its first coding alone (MAG-6466). The set
// is raw: SendDirectRelay passes it through common.FilterUpstreamReplyMetadata before it
// leaves the sender (MAG-3104).
func convertHTTPHeadersToMetadata(headers map[string][]string) []pairingtypes.Metadata {
	metadata := make([]pairingtypes.Metadata, 0, len(headers))
	for name, values := range headers {
		if len(values) > 0 {
			// Use first value (most headers are single-value)
			value := values[0]
			if len(values) > 1 && strings.EqualFold(name, "Content-Encoding") {
				value = strings.Join(values, ", ")
			}
			metadata = append(metadata, pairingtypes.Metadata{
				Name:  name,
				Value: value,
			})
		}
	}
	return metadata
}
