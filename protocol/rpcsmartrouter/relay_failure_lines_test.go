package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// failureLines are the messages a failed attempt or a failed relay can be written under.
var failureLines = []string{
	"could not send relay to provider",
	"direct RPC relay error",
	"direct RPC relay failed in goroutine",
	"failed relay, insufficient results",
}

// failureLine is one line a failure was written under: its message and level.
type failureLine struct{ message, level string }

// failureLinesOf counts the failure lines written for guid at info or above, by message and level.
// Every one of them carries the request's GUID.
func failureLinesOf(guid uint64) (map[failureLine]int, []map[string]any) {
	mine := `"GUID":"` + strconv.FormatUint(guid, 10) + `"`
	counts := map[failureLine]int{}
	var records []map[string]any
	for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		if !strings.Contains(string(record), mine) {
			continue
		}
		var fields map[string]any
		if json.Unmarshal(record, &fields) != nil {
			continue
		}
		message, _ := fields["message"].(string)
		level, _ := fields["level"].(string)
		if level == "debug" || level == "trace" {
			continue
		}
		for _, failure := range failureLines {
			if message == failure {
				counts[failureLine{message, level}]++
				records = append(records, fields)
			}
		}
	}
	return counts, records
}

// TestRelayFailure_EachFailureIsLoggedOnce_MAG5998: a relay whose every attempt fails writes, at info
// or above, one ERROR line per failed attempt ("could not send relay to provider", classified), the
// sender's INFO line for it ("direct RPC relay failed in goroutine"), and one classified ERROR line
// for the relay ("failed relay, insufficient results").
func TestRelayFailure_EachFailureIsLoggedOnce_MAG5998(t *testing.T) {
	rand.InitRandomSeed()
	var metricMu sync.Mutex
	metricTotal := 0
	common.SetErrorMetricsCallback(func(_ uint32, _, _ string, _ bool, _, _ string, _ common.ErrorSource) {
		metricMu.Lock()
		defer metricMu.Unlock()
		metricTotal++
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	read := captureRelayEnds(t)

	cases := []struct {
		name         string
		chainID      string
		apiInterface string
		parser       chainlib.ChainParser
		handler      http.HandlerFunc
		url, method  string
		request      string
		// wantMetric is what the error metric counts per failed attempt, the relay's count apart.
		// A JSON-RPC attempt counts 2, the sender's and the results manager's: the known double
		// count, which MAG-6003 removes. A REST attempt failed on its status counts 1.
		wantMetric int
	}{
		{
			"REST read, every upstream answers 503", "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
			relayEndReply(http.StatusServiceUnavailable, "", 0), "/cosmos/bank/v1beta1/balances/cosmos1demoacme", http.MethodGet, "", 1,
		},
		{
			"JSON-RPC read, every upstream answers 507", "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
			relayEndReply(507, "", 0), "", http.MethodPost, relayEndRead, 2,
		},
		{
			"JSON-RPC read, every upstream drops the connection", "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
			http.HandlerFunc(dropConnection), "", http.MethodPost, relayEndRead, 2,
		},
		{
			"JSON-RPC write, every upstream answers 507", "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
			relayEndReply(507, "", 0), "", http.MethodPost, relayEndWrite, 2,
		},
	}
	for tcIndex, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newRelayEndServer(t, tc.chainID, tc.apiInterface, tc.parser,
				relayEndNode{"node-a", tc.handler}, relayEndNode{"node-b", tc.handler})
			guid := relayEndCaseGUID("mag5998 " + tc.name)

			utils.ClearDebugLogBuffer()
			metricMu.Lock()
			metricTotal = 0
			metricMu.Unlock()
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
			defer cancel()
			_, err := server.SendRelay(ctx, tc.url, tc.request, tc.method, relayEndNoCustomerID, "", nil, nil)
			require.Error(t, err, "tc #%d", tcIndex)

			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, read(), guid)), &event))
			attempts, isList := event["attempts"].([]any)
			require.True(t, isList, "attempts, tc #%d", tcIndex)
			require.NotEmpty(t, attempts, "tc #%d", tcIndex)

			counts, records := failureLinesOf(guid)
			require.Equal(t, map[failureLine]int{
				{"could not send relay to provider", "error"}:    len(attempts),
				{"direct RPC relay failed in goroutine", "info"}: len(attempts),
				{"failed relay, insufficient results", "error"}:  1,
			}, counts, "one ERROR line per failed attempt and one for the relay, tc #%d", tcIndex)
			for _, record := range records {
				if record["message"] == "failed relay, insufficient results" {
					name, _ := record["error_name"].(string)
					require.NotEmpty(t, name, "the relay's line is classified, tc #%d", tcIndex)
				}
			}

			metricMu.Lock()
			defer metricMu.Unlock()
			require.Equal(t, tc.wantMetric*len(attempts)+1, metricTotal, "the error metric, tc #%d", tcIndex)
		})
	}
}

// TestRelayFailure_AnUnreadWriteCopyIsLoggedAtError_MAG5998: a write goes to every upstream, and
// the request answers on the first acceptance. A copy that fails after that is read by no relay
// processor, so "could not send relay to provider" is never written for it: the sender's line is
// its only line, at ERROR, so a router run at --log-level warn still shows it.
func TestRelayFailure_AnUnreadWriteCopyIsLoggedAtError_MAG5998(t *testing.T) {
	rand.InitRandomSeed()
	captureRelayEnds(t)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndTxHash, 0)},
		relayEndNode{"node-b", relayEndReply(507, "", 300*time.Millisecond)})
	guid := relayEndCaseGUID("mag5998 an unread write copy")

	utils.ClearDebugLogBuffer()
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
	defer cancel()
	_, err := server.SendRelay(ctx, "", relayEndWrite, http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	require.NoError(t, err)

	// node-b answers 300 ms after node-a; its copy is delivered within the stateful linger.
	var counts map[failureLine]int
	var records []map[string]any
	require.Eventually(t, func() bool {
		counts, records = failureLinesOf(guid)
		return len(records) > 0
	}, 3*time.Second, 20*time.Millisecond, "node-b's copy wrote no failure line at info or above")
	time.Sleep(200 * time.Millisecond)
	counts, records = failureLinesOf(guid)
	require.Equal(t, map[failureLine]int{{"direct RPC relay failed in goroutine", "error"}: 1}, counts)
	require.Equal(t, "node-b", records[0]["endpoint"])
	name, _ := records[0]["error_name"].(string)
	require.NotEmpty(t, name, "the line is classified")
}

// unreadInfoLines are narrative lines no reader uses, written at debug. Each is named by its file and
// message; the test fails when one is written at another level or its message moves.
var unreadInfoLines = []struct{ file, message string }{
	{"protocol/routersession/consumer_session_manager.go", "🔎 CALCULATING VALID ADDRESSES"},
	{"protocol/routersession/consumer_session_manager.go", "CALCULATION RESULT"},
	{"protocol/routersession/consumer_session_manager.go", "Provider selected via header"},
	{"protocol/routersession/consumer_session_manager.go", "stateful relay broadcasting to the backup tier as well"},
	{"protocol/chainlib/protocol_message.go", "CrossValidation parameters parsed"},
	{"protocol/rpcsmartrouter/spec_reverifier.go", "Provider validated successfully"},
	{"protocol/rpcsmartrouter/rpcsmartrouter_server.go", "[+] init relay succeeded"},
	{"protocol/chainlib/chain_fetcher.go", "starting validation for url"},
	{"protocol/chainlib/chain_fetcher.go", "[+] verified successfully"},
	{"protocol/chainlib/rest.go", "Sending request to node from provider"},
	{"protocol/chainlib/graphql.go", "Sending request to node from provider"},
}

func TestUnreadInfoLines_AreDebug_MAG5998(t *testing.T) {
	for i, line := range unreadInfoLines {
		path := filepath.Join("..", "..", line.file)
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		require.NoError(t, err, "tc #%d", i)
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
			if text, err := strconv.Unquote(literal.Value); err != nil || text != line.message {
				return true
			}
			if selector, isSelector := call.Fun.(*ast.SelectorExpr); isSelector {
				functions = append(functions, selector.Sel.Name)
			}
			return true
		})
		require.NotEmpty(t, functions, "%q is written in %s, tc #%d", line.message, line.file, i)
		for _, function := range functions {
			require.Equal(t, "FormatDebug", function, "%q in %s, tc #%d", line.message, line.file, i)
		}
	}
}

// TestRelayFailure_TheRoutersOwnCancellationsWriteNoErrorLine_MAG5998: an attempt the router or the
// client cut off writes no failure line at info or above, whether or not the request has stopped:
// a hedge's loser, an attempt whose client hung up, a write copy cut off after the stateful linger.
// An upstream that stays silent until the caller's deadline is a hang, the endpoint's failure: its
// one line is an ERROR, as main's "direct RPC relay error" was.
func TestRelayFailure_TheRoutersOwnCancellationsWriteNoErrorLine_MAG5998(t *testing.T) {
	rand.InitRandomSeed()
	// The linger case's premise is a debug line, which reaches the debug buffer only at the debug
	// level, and a test that ran a command before this one leaves the level at that command's.
	utils.SetGlobalLoggingLevel("debug")
	read := captureRelayEnds(t)
	const balance = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
	send := func(t *testing.T, name string, ctx context.Context, body string, nodes ...relayEndNode) uint64 {
		server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), nodes...)
		guid := relayEndCaseGUID("mag5998 cancellation " + name)
		utils.ClearDebugLogBuffer()
		_, _ = server.SendRelay(utils.WithUniqueIdentifier(ctx, guid), "", body, http.MethodPost, relayEndNoCustomerID, "", nil, nil)
		return guid
	}

	t.Run("a hedge's loser", func(t *testing.T) {
		// The first attempt goes to either upstream; the loser exists when it went to the silent one.
		for round := 0; round < 10; round++ {
			guid := send(t, "hedge "+strconv.Itoa(round), context.Background(), relayEndRead,
				relayEndNode{"node-a", relayEndSilent}, relayEndNode{"node-b", relayEndReply(http.StatusOK, balance, 0)})
			if !strings.Contains(onlyRelayEnd(t, read(), guid), `"outcome":"cancelled"`) {
				continue
			}
			time.Sleep(300 * time.Millisecond)
			counts, _ := failureLinesOf(guid)
			require.Empty(t, counts)
			return
		}
		t.Fatal("premise: no round sent the silent upstream first")
	})
	t.Run("the client hung up", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(300*time.Millisecond, cancel)
		guid := send(t, "client", ctx, relayEndRead, relayEndNode{"node-a", relayEndSilent})
		time.Sleep(300 * time.Millisecond)
		counts, _ := failureLinesOf(guid)
		require.Empty(t, counts)
	})
	t.Run("a write copy cut off after the linger", func(t *testing.T) {
		guid := send(t, "linger", context.Background(), relayEndWrite,
			relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndTxHash, 0)}, relayEndNode{"node-b", relayEndSilent})
		require.Eventually(t, func() bool {
			for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
				if strings.Contains(string(record), `"GUID":"`+strconv.FormatUint(guid, 10)+`"`) &&
					strings.Contains(string(record), `"message":"direct RPC relay failed in goroutine"`) {
					return true
				}
			}
			return false
		}, statefulDeliveryLinger+3*time.Second, 50*time.Millisecond, "premise: node-b's copy is cut off")
		counts, _ := failureLinesOf(guid)
		require.Empty(t, counts)
	})
	t.Run("an upstream silent until the caller's deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		guid := send(t, "deadline", ctx, relayEndRead, relayEndNode{"node-a", relayEndSilent})
		require.Eventually(t, func() bool { counts, _ := failureLinesOf(guid); return len(counts) > 0 },
			3*time.Second, 50*time.Millisecond, "the hang wrote no line at info or above")
		time.Sleep(200 * time.Millisecond)
		counts, _ := failureLinesOf(guid)
		require.Equal(t, map[failureLine]int{{"direct RPC relay failed in goroutine", "error"}: 1}, counts)
	})
}

// TestFailedAttemptLineLevel_MAG5998: the sender's line for a failed attempt is debug for a
// cancellation, ERROR for an attempt that ends after the request stopped, and INFO otherwise. A
// not-found and an attempt the router never sent stay INFO after the request stopped: the relay
// processor's line for the first is the node's answer and for the second the debug "relay not sent
// to provider", so neither has an ERROR line to stand in for.
func TestFailedAttemptLineLevel_MAG5998(t *testing.T) {
	cases := []struct {
		name                                           string
		cancelled, neverSent, notFound, requestStopped bool
		want                                           attemptLineLevel
	}{
		{"a failure the relay processor reads", false, false, false, false, attemptLineInfo},
		{"a failure after the request stopped", false, false, false, true, attemptLineError},
		{"a cancellation", true, false, false, false, attemptLineDebug},
		{"a cancellation after the request stopped", true, false, false, true, attemptLineDebug},
		{"a not-found after the request stopped", false, false, true, true, attemptLineInfo},
		{"never sent", false, true, false, false, attemptLineInfo},
		{"never sent, after the request stopped", false, true, false, true, attemptLineInfo},
	}
	for tcIndex, tc := range cases {
		require.Equal(t, tc.want, failedAttemptLineLevel(tc.cancelled, tc.neverSent, tc.notFound, tc.requestStopped), "tc #%d: %s", tcIndex, tc.name)
	}
}

// TestRequestHasStopped_MAG5998: the request has stopped once the state machine has named its stop
// reason, or once the batch's context has ended before it could. A hang at the caller's deadline
// ends with the request, and the task loop may set the reason only after the attempt has written its
// line; a try of the router's own relay is never given a reason.
func TestRequestHasStopped_MAG5998(t *testing.T) {
	live := context.Background()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	hungUp, hangUp := context.WithCancel(context.Background())
	hangUp()

	running := &relaycore.RelayProcessor{}
	stopped := &relaycore.RelayProcessor{}
	stopped.SetStopReason(relaycore.StopReasonProcessingTimeout)

	require.False(t, requestHasStopped(live, running), "a request still running")
	require.True(t, requestHasStopped(live, stopped), "the state machine named the stop")
	require.True(t, requestHasStopped(expired, running), "the caller's deadline passed before the stop was named")
	require.True(t, requestHasStopped(hungUp, running), "the caller hung up, or the router's own try ended")
}
