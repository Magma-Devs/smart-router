package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// perRequestNarrative is the narrative a relay writes on its way, by message, with the fields each
// line carries. Every line is debug: the relay's relay_end, written at every level, holds what
// readers take from them.
var perRequestNarrative = map[string][]string{
	"Consumer received a new JSON-RPC request": {"GUID", "request_id", "task_id", "tx_id", "path", "seed", "body", "dappID", "headers"},
	"Choosing providers":                       {"GUID", "validAddresses", "ignoredProvidersList", "chosenProviders", "addon", "extensions", "stateful"},
	"Relay received a node error":              {"GUID", "Error", "provider", "Request"},
	"[StateMachine] policy.Decide":             {"GUID", "action", "reason", "batchNumber"},
}

// TestPerRequestNarrative_OnlyRelayEndAtInfo_MAG6012: a relay through a router's JSON-RPC listener
// whose first upstream answers a node error and whose retry succeeds writes, at --log-level info,
// its relay_end with the caller's ids and attempts, and none of the narrative lines. At debug it
// writes each of them, at debug, with the fields it always carried.
func TestPerRequestNarrative_OnlyRelayEndAtInfo_MAG6012(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	read := captureRelayEnds(t)

	// The first request of a relay to reach either upstream gets the node error and the next the
	// balance, so each relay is one node error and a retry that succeeds, whichever upstream goes first.
	var calls atomic.Int32
	nodeErrorOnce := func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			relayEndReply(http.StatusOK, relayEndNodeDown, 0)(w, r)
			return
		}
		relayEndReply(http.StatusOK, relayEndBalance, 0)(w, r)
	}
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", nodeErrorOnce}, relayEndNode{"node-b", nodeErrorOnce})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, HealthCheckPath: common.DEFAULT_HEALTH_PATH}
	listener := chainlib.NewJrpcChainListener(ctx, endpoint, server, nil, logs, nil, NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	address := listener.GetListeningAddress()

	// relay sends one request at level and returns its relay_end and every other line of it.
	relay := func(t *testing.T, level string) (map[string]any, []map[string]any) {
		t.Helper()
		utils.SetGlobalLoggingLevel(level)
		utils.ClearDebugLogBuffer()
		calls.Store(0)
		requestID := "req-mag6012-" + level
		request, err := http.NewRequest(http.MethodPost, "http://"+address+"/", bytes.NewBufferString(relayEndRead))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Request-Id", requestID)
		request.Header.Set("X-Task-Id", "task-mag6012")
		request.Header.Set("X-Tx-Id", "tx-mag6012")
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		_ = response.Body.Close()
		require.Equal(t, http.StatusOK, response.StatusCode)

		var event map[string]any
		for _, line := range read() {
			var fields map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &fields))
			if fields["request_id"] == requestID {
				require.Nil(t, event, "one relay_end per relay")
				event = fields
			}
		}
		require.NotNil(t, event, "the relay's relay_end, at %s", level)
		guid, _ := event["GUID"].(string)
		require.NotEmpty(t, guid)
		mine := `"GUID":"` + guid + `"`
		var lines []map[string]any
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
			if !bytes.Contains(record, []byte(mine)) {
				continue
			}
			var fields map[string]any
			require.NoError(t, json.Unmarshal(record, &fields))
			if fields["event"] != "relay_end" {
				lines = append(lines, fields)
			}
		}
		return event, lines
	}

	t.Run("info", func(t *testing.T) {
		event, lines := relay(t, "info")
		for field, want := range map[string]string{"request_id": "req-mag6012-info", "task_id": "task-mag6012", "tx_id": "tx-mag6012", "outcome": relayOutcomeOK} {
			require.Equal(t, want, event[field], field)
		}
		attempts, isList := event["attempts"].([]any)
		require.True(t, isList, "the event lists the node error and the retry")
		require.Len(t, attempts, 2)
		for _, line := range lines {
			message, _ := line["message"].(string)
			_, isNarrative := perRequestNarrative[message]
			require.False(t, isNarrative, "%q is written at --log-level info", message)
		}
	})

	t.Run("debug", func(t *testing.T) {
		event, lines := relay(t, "debug")
		require.Equal(t, relayOutcomeOK, event["outcome"])
		seen := map[string]int{}
		for _, line := range lines {
			message, _ := line["message"].(string)
			keys, isNarrative := perRequestNarrative[message]
			if !isNarrative {
				continue
			}
			if message == "[StateMachine] policy.Decide" && line["action"] != "retry" {
				continue
			}
			seen[message]++
			require.Equal(t, "debug", line["level"], "%q", message)
			for _, key := range keys {
				require.Contains(t, line, key, "%q keeps its field %q", message, key)
			}
		}
		require.Equal(t, map[string]int{
			"Consumer received a new JSON-RPC request": 1,
			"Choosing providers":                       2,
			"Relay received a node error":              1,
			"[StateMachine] policy.Decide":             1,
		}, seen, "the narrative of one node error and its retry")
	})
}

// narrativeLevels names each per-request narrative and failure-restatement call site and the
// function that writes it. The demoted lines are FormatDebug (or a helper that writes at debug); an
// error a function returns and its caller logs is built with FormatErrorSilent, which returns
// FormatError's text and writes no line; the lines still read elsewhere, and each WARN or ERROR
// restatement that neither another WARN or ERROR line nor a relay_end recorded series counts, keep
// their level. The test fails when a line's level or message moves.
var narrativeLevels = []struct{ file, message, function string }{
	{"protocol/chainlib/jsonRPC.go", "Consumer received a new JSON-RPC request", "FormatDebug"},
	{"protocol/chainlib/rest.go", "Consumer received a new REST non-POST request", "FormatDebug"},
	{"protocol/chainlib/rest.go", "Consumer received a new REST POST request", "logReceivedWithSeedAfterDapp"},
	{"protocol/chainlib/graphql.go", "Consumer received a new GraphQL request", "logReceivedWithSeedAfterDapp"},
	{"protocol/chainlib/grpc.go", "in <<< GRPC Relay ", "FormatDebug"},
	{"protocol/chainlib/tendermintRPC.go", "in <<<", "FormatDebug"},
	{"protocol/chainlib/tendermintRPC.go", "urirpc in <<<", "FormatDebug"},
	{"protocol/routersession/consumer_session_manager.go", "Choosing providers", "FormatDebug"},
	{"protocol/relaycore/unified_relay_state_machine.go", "[StateMachine] policy.Decide", "FormatDebug"},
	{"protocol/relaycore/unified_relay_state_machine.go", "[StateMachine] cross-validation stopped at the attempt window: agreement reached, but the providers from the missing groups have not answered", "FormatDebug"},
	{"protocol/relaycore/relay_processor.go", "Relay received a node error", "FormatDebug"},
	{"protocol/relaycore/relay_processor.go", "🔍 [Quorum] Nil replies reached quorum", "FormatDebug"},
	{"protocol/relaycore/relay_processor.go", "🔍 [Quorum Validation] Starting consensus check", "FormatDebug"},
	{"protocol/relaycore/relay_processor.go", "🔍 [Quorum] Response groups summary", "FormatDebug"},
	{"protocol/relaycore/relay_processor.go", "✅ [Quorum] CONSENSUS REACHED", "FormatDebug"},
	{"protocol/relaycore/relay_processor.go", "✅ [ProcessingResult] Quorum formed with success responses", "FormatDebug"},

	// Failure restatements another line of the same failure stands in for.
	{"protocol/rpcsmartrouter/rpcsmartrouter_server.go", "endpoint produced no response before the budget ran out", "FormatDebug"},
	{"protocol/metrics/rpcconsumer_logs.go", "UniqueGuidResponseForError", "FormatDebugErr"},
	{"protocol/chainlib/chainproxy/rpcInterfaceMessages/jsonRPCMessage.go", "failed unmarshaling JsonrpcMessage", "FormatErrorSilent"},

	// Failure restatements the fleet Loki counts from relay_end: smartrouter_relay_errors by
	// stop_reason AllProvidersExhausted, and smartrouter_relay_first_failed_attempt and
	// smartrouter_relay_errors by the node_error outcome.
	{"protocol/relaycore/unified_relay_state_machine.go", circuitBreakerLine, "FormatDebug"},
	{"protocol/relaycore/results_manager.go", nodeErrorReplyLine, "LogCodedNodeAnswer"},

	// Still read elsewhere, or not covered by relay_end.
	{"protocol/rpcsmartrouter/rpcsmartrouter_server.go", "skipping endpoint due to consistency check", "FormatInfo"},
	{"protocol/chainlib/grpc.go", "in <<< GRPC stream subscribe", "FormatInfo"},
	{"protocol/routersession/consumer_session_manager.go", "[BackupProviders] Static providers exhausted — entering backup fallback", "FormatInfo"},
	{"protocol/routersession/consumer_session_manager.go", "[BackupProviders] No eligible backup providers after filtering (all ignored or addon mismatch)", "FormatInfo"},
	{"protocol/routersession/consumer_session_manager.go", "[BackupProviders] Asking optimizer to select from backup candidates", "FormatInfo"},
	{"protocol/routersession/consumer_session_manager.go", "[BackupProviders] Optimizer returned no selection from backup candidates", "FormatInfo"},
	{"protocol/routersession/consumer_session_manager.go", "[BackupProviders] Optimizer selected backup providers", "FormatInfo"},
	// Their return value is the relay's error; a level that is off would drop its fields.
	{"protocol/relaycore/relay_processor.go", "cross-validation failed: per-group quorum not reached", "FormatInfo"},
	{"protocol/relaycore/relay_processor.go", "cross-validation failed: agreement threshold not reached", "FormatInfo"},
	{"protocol/relaycore/relay_processor.go", "❌ [Quorum] FAILED - Majority count is less than required quorum size", "FormatInfo"},
	{"protocol/relaycore/relay_processor.go", "cross-validation failed: group-diversity requirement not met", "FormatInfo"},
	// WARN and ERROR restatements that no other WARN or ERROR line stands in for and no relay_end
	// recorded series counts: smartrouter_warn_error_lines counts them by message.
	{"protocol/relaycore/unified_relay_state_machine.go", "Relay processing timeout expired", "FormatWarning"},
	{"protocol/chainlib/chainproxy/rpcclient/handler.go", "Unsolicited RPC response", "FormatWarning"},
	{"protocol/chainlib/base_chain_parser.go", "API was found on a different connection type", "FormatWarning"},
	{"protocol/chainlib/proxy_http.go", "Received invalid status code", "FormatWarning"},
	{"protocol/chainlib/node_error_handler.go", "provider node error", "LogCodedError"},
	{"protocol/parser/parser.go", "blockParsing - rpcInput is error", "FormatError"},
	// The ERROR line that stands in for "failed unmarshaling JsonrpcMessage".
	{"protocol/chainlib/chain_fetcher.go", "failed creating NewParsableRPCInput from CustomParsingMessage", "FormatError"},
}

// deletedRestatements are written nowhere: the WARN "all selectable providers failed consistency
// validation; serving from stale fallback" of the same request stands in for the first.
var deletedRestatements = []struct{ file, message string }{
	{"protocol/rpcsmartrouter/rpcsmartrouter_server.go", "consistency fallback accepted stale endpoint batch"},
}

// callsWithMessage returns the name of each function called with message as its first argument in
// the Go file at path.
func callsWithMessage(t *testing.T, path, message string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	require.NoError(t, err)
	var functions []string
	ast.Inspect(file, func(node ast.Node) bool {
		call, isCall := node.(*ast.CallExpr)
		if !isCall || len(call.Args) == 0 {
			return true
		}
		literal, isLiteral := call.Args[0].(*ast.BasicLit)
		if !isLiteral || literal.Kind != token.STRING {
			return true
		}
		if text, err := strconv.Unquote(literal.Value); err != nil || text != message {
			return true
		}
		switch fun := call.Fun.(type) {
		case *ast.SelectorExpr:
			functions = append(functions, fun.Sel.Name)
		case *ast.Ident:
			functions = append(functions, fun.Name)
		}
		return true
	})
	return functions
}

func TestPerRequestNarrative_Levels_MAG6012(t *testing.T) {
	for i, line := range narrativeLevels {
		functions := callsWithMessage(t, filepath.Join("..", "..", line.file), line.message)
		require.NotEmpty(t, functions, "%q is written in %s, tc #%d", line.message, line.file, i)
		for _, function := range functions {
			require.Equal(t, line.function, function, "%q in %s, tc #%d", line.message, line.file, i)
		}
	}
	for i, line := range deletedRestatements {
		require.Empty(t, callsWithMessage(t, filepath.Join("..", "..", line.file), line.message), "%q is written in %s, tc #%d", line.message, line.file, i)
	}

	// The REST POST and GraphQL received lines are written by logReceivedWithSeedAfterDapp.
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Join("..", "..", "protocol/chainlib/listener_http.go"), nil, 0)
	require.NoError(t, err)
	var writers []string
	for _, decl := range file.Decls {
		function, isFunction := decl.(*ast.FuncDecl)
		if !isFunction || function.Name.Name != "logReceivedWithSeedAfterDapp" {
			continue
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			if call, isCall := node.(*ast.CallExpr); isCall {
				if selector, isSelector := call.Fun.(*ast.SelectorExpr); isSelector {
					if pkg, isIdent := selector.X.(*ast.Ident); isIdent && pkg.Name == "utils" && len(selector.Sel.Name) > len("Format") && selector.Sel.Name[:len("Format")] == "Format" {
						writers = append(writers, selector.Sel.Name)
					}
				}
			}
			return true
		})
	}
	require.Equal(t, []string{"FormatDebug"}, writers, "logReceivedWithSeedAfterDapp writes its line at debug")
}

// TestPerRequestNarrative_GRPCCallerIDsAtInfo_MAG6012: a gRPC call writes no request line at
// --log-level info; its relay_end carries the caller's x-request-id, x-task-id and x-tx-id.
func TestPerRequestNarrative_GRPCCallerIDsAtInfo_MAG6012(t *testing.T) {
	read := captureRelayEnds(t)
	client := startRelayEndGRPCRouter(t, `{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}`, startStalledReflectionNode(t))
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	utils.ClearDebugLogBuffer()

	callCtx, callCancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(),
		"x-request-id", "req-mag6012-grpc",
		"x-task-id", "task-mag6012-grpc",
		"x-tx-id", "tx-mag6012-grpc",
	), 10*time.Second)
	defer callCancel()
	require.NoError(t, client.Invoke(callCtx, "/"+relayEndGRPCMethod, wrapperspb.Int64(5), &wrapperspb.Int64Value{}))

	events := read()
	require.Len(t, events, 1, "one relay_end per gRPC call")
	for field, want := range map[string]string{"request_id": "req-mag6012-grpc", "task_id": "task-mag6012-grpc", "tx_id": "tx-mag6012-grpc"} {
		require.Equal(t, want, relayEndField(t, events[0], field), field)
	}
	for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		require.NotContains(t, string(record), `"message":"in <<< GRPC Relay "`, "the request line is written at --log-level info")
	}
}

// failureRestatements are the lines that restate a failed relay's facts and are debug: relay_end
// records them, and another WARN or ERROR line of the same failure stands in for each.
var failureRestatements = map[string]bool{
	"UniqueGuidResponseForError":                              true,
	"endpoint produced no response before the budget ran out": true,
	"consistency fallback accepted stale endpoint batch":      true,
}

// TestFailedRequest_OnlyRelayEndAtInfo_MAG6012: a relay through a router's JSON-RPC listener that
// every upstream answers 503 writes, at --log-level info, its relay_end, its ERROR failure line
// ("jsonrpc http"), and none of the restatements that line stands in for. At debug it writes them,
// at debug.
func TestFailedRequest_OnlyRelayEndAtInfo_MAG6012(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	read := captureRelayEnds(t)

	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusServiceUnavailable, relayEndNodeDown, 0)},
		relayEndNode{"node-b", relayEndReply(http.StatusServiceUnavailable, relayEndNodeDown, 0)})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, HealthCheckPath: common.DEFAULT_HEALTH_PATH}
	listener := chainlib.NewJrpcChainListener(ctx, endpoint, server, nil, logs, nil, NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	address := listener.GetListeningAddress()

	// relay sends one request at level and returns its relay_end and every other line of it.
	relay := func(t *testing.T, level string) (map[string]any, []map[string]any) {
		t.Helper()
		utils.SetGlobalLoggingLevel(level)
		utils.ClearDebugLogBuffer()
		requestID := "req-mag6012-failed-" + level
		request, err := http.NewRequest(http.MethodPost, "http://"+address+"/", bytes.NewBufferString(relayEndRead))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Request-Id", requestID)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		_ = response.Body.Close()
		require.Equal(t, http.StatusServiceUnavailable, response.StatusCode, "the client gets the upstreams' own status")

		var event map[string]any
		for _, line := range read() {
			var fields map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &fields))
			if fields["request_id"] == requestID {
				require.Nil(t, event, "one relay_end per relay")
				event = fields
			}
		}
		require.NotNil(t, event, "the relay's relay_end, at %s", level)
		guid, _ := event["GUID"].(string)
		require.NotEmpty(t, guid)
		mine := `"GUID":"` + guid + `"`
		var lines []map[string]any
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
			if !bytes.Contains(record, []byte(mine)) {
				continue
			}
			var fields map[string]any
			require.NoError(t, json.Unmarshal(record, &fields))
			if fields["event"] != "relay_end" {
				lines = append(lines, fields)
			}
		}
		return event, lines
	}

	t.Run("info", func(t *testing.T) {
		event, lines := relay(t, "info")
		require.NotEqual(t, relayOutcomeOK, event["outcome"])
		require.NotEmpty(t, event["error"], "relay_end carries the failure")
		attempts, isList := event["attempts"].([]any)
		require.True(t, isList, "relay_end lists the failed attempts")
		require.Len(t, attempts, 2)
		failureLine := false
		for _, line := range lines {
			message, _ := line["message"].(string)
			require.False(t, failureRestatements[message], "%q is written at --log-level info", message)
			_, isNarrative := perRequestNarrative[message]
			require.False(t, isNarrative, "%q is written at --log-level info", message)
			if message == "jsonrpc http" {
				failureLine = true
				require.Equal(t, "error", line["level"], "the failure line stays ERROR")
			}
		}
		require.True(t, failureLine, "the ERROR failure line that stands in for the restatements")
	})

	t.Run("debug", func(t *testing.T) {
		_, lines := relay(t, "debug")
		seen := false
		for _, line := range lines {
			if line["message"] == "UniqueGuidResponseForError" {
				seen = true
				require.Equal(t, "debug", line["level"])
			}
		}
		require.True(t, seen, "the failed relay writes UniqueGuidResponseForError at debug")
	})
}

const (
	circuitBreakerLine = "Circuit breaker: all providers exhausted, stopping new attempts — relays already in flight may still answer"
	nodeErrorReplyLine = "received node error reply from provider"
)

// countedFromRelayEnd are the failure restatements the fleet Loki counts from relay_end, with the
// fields each keeps at debug.
var countedFromRelayEnd = map[string][]string{
	circuitBreakerLine: {"GUID", "batchNumber", "stillInFlight"},
	nodeErrorReplyLine: {"GUID", "provider", "statusCode", "api", "error_name", "error"},
}

// firstFailedAttempt is the regexp smartrouter_relay_first_failed_attempt:count1m reads a relay_end
// line with (devops-magmadevs, smart-router-fleet-loki recording rules): the first attempt the line
// lists with a failed outcome, its outcome and error_code written together in this order.
var firstFailedAttempt = regexp.MustCompile(`"outcome":"(node_error|rate_limited|timeout|transport_error|not_sent)","error_code":"([^"]*)"`)

// TestNodeErrorsExhaustThePool_OnlyRelayEndAtInfo_MAG6073: a relay through a router's JSON-RPC
// listener whose two upstreams both answer a node error that blames the endpoint ends with the pool
// exhausted. At --log-level info it writes neither the circuit-breaker line nor the node-error
// reply line; its relay_end carries what the recorded series count instead: outcome node_error,
// stop_reason AllProvidersExhausted, and a first failed attempt with outcome node_error and its
// error_code. At debug it writes both lines, at debug, with their fields.
func TestNodeErrorsExhaustThePool_OnlyRelayEndAtInfo_MAG6073(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	read := captureRelayEnds(t)

	nodeDown := relayEndReply(http.StatusOK, relayEndNodeDown, 0)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", nodeDown}, relayEndNode{"node-b", nodeDown})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, HealthCheckPath: common.DEFAULT_HEALTH_PATH}
	listener := chainlib.NewJrpcChainListener(ctx, endpoint, server, nil, logs, nil, NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	address := listener.GetListeningAddress()

	// relay sends one request at level and returns its relay_end line, parsed and as written, and
	// every other line of it.
	relay := func(t *testing.T, level string) (map[string]any, string, []map[string]any) {
		t.Helper()
		utils.SetGlobalLoggingLevel(level)
		utils.ClearDebugLogBuffer()
		requestID := "req-mag6073-" + level
		request, err := http.NewRequest(http.MethodPost, "http://"+address+"/", bytes.NewBufferString(relayEndRead))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Request-Id", requestID)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		_ = response.Body.Close()

		var event map[string]any
		var raw string
		for _, line := range read() {
			var fields map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &fields))
			if fields["request_id"] == requestID {
				require.Nil(t, event, "one relay_end per relay")
				event, raw = fields, line
			}
		}
		require.NotNil(t, event, "the relay's relay_end, at %s", level)
		guid, _ := event["GUID"].(string)
		require.NotEmpty(t, guid)
		mine := `"GUID":"` + guid + `"`
		var lines []map[string]any
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
			if !bytes.Contains(record, []byte(mine)) {
				continue
			}
			var fields map[string]any
			require.NoError(t, json.Unmarshal(record, &fields))
			if fields["event"] != "relay_end" {
				lines = append(lines, fields)
			}
		}
		return event, raw, lines
	}

	t.Run("info", func(t *testing.T) {
		event, raw, lines := relay(t, "info")
		// What smartrouter_relay_errors:count1m reads: the request's outcome and stop_reason.
		require.Equal(t, "node_error", event["outcome"], raw)
		require.Equal(t, "AllProvidersExhausted", event["stop_reason"], "the circuit breaker's stop, as the series counts it")
		attempts, isList := event["attempts"].([]any)
		require.True(t, isList, "relay_end lists the attempts")
		require.Len(t, attempts, 2, "one node error from each upstream")
		// What smartrouter_relay_first_failed_attempt:count1m reads, off the line as written.
		match := firstFailedAttempt.FindStringSubmatch(raw)
		require.NotNil(t, match, "the first failed attempt, as the recorded series reads it: %s", raw)
		require.Equal(t, "node_error", match[1])
		verdict, known := common.RouterErrorByName(match[2])
		require.True(t, known, "the attempt's error_code is a registered verdict: %q", match[2])
		require.True(t, verdict.EndpointAtFault(), "%s blames the endpoint: the reply line was ERROR for it", verdict.Name)
		for _, line := range lines {
			message, _ := line["message"].(string)
			_, isCounted := countedFromRelayEnd[message]
			require.False(t, isCounted, "%q is written at --log-level info, at %v", message, line["level"])
		}
	})

	t.Run("debug", func(t *testing.T) {
		_, _, lines := relay(t, "debug")
		seen := map[string]int{}
		for _, line := range lines {
			message, _ := line["message"].(string)
			keys, isCounted := countedFromRelayEnd[message]
			if !isCounted {
				continue
			}
			seen[message]++
			require.Equal(t, "debug", line["level"], "%q", message)
			for _, key := range keys {
				require.Contains(t, line, key, "%q keeps its field %q", message, key)
			}
		}
		require.Equal(t, map[string]int{circuitBreakerLine: 1, nodeErrorReplyLine: 2}, seen,
			"one circuit-breaker line per request, one node-error line per attempt")
	})
}
