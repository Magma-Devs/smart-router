package routersession

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// captureAtWarn runs fn with the router at --log-level warn and returns every line it wrote.
func captureAtWarn(t *testing.T, fn func()) []map[string]any {
	t.Helper()
	utils.SetGlobalLoggingLevel("warn")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel(testLogLevel) })
	utils.EnableDebugLogBuffer(debugRingCapacity)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()

	fn()

	var records []map[string]any
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, debugRingCapacity) {
		record := map[string]any{}
		if json.Unmarshal(line, &record) == nil {
			records = append(records, record)
		}
	}
	return records
}

func requireLifecycleEvent(t *testing.T, record map[string]any, event, level, upstream string) {
	t.Helper()
	require.NotNil(t, record, "the %s line is written at --log-level warn", event)
	require.Equal(t, event, record["event"])
	require.Equal(t, float64(1), record["schema"])
	require.Equal(t, level, record["level"], "the line keeps its level")
	require.Equal(t, upstream, record["upstream"])
	require.Contains(t, record, "chain")
	require.Contains(t, record, "api_interface")
}

// A block and its release carry their messages, their own fields and the declared ones, and are
// written at --log-level warn, where the plain INFO lines are not.
func TestLifecycleEvents_BlockAndReleaseAtWarn(t *testing.T) {
	csm := CreateConsumerSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))
	address := csm.validAddresses[0]

	records := captureAtWarn(t, func() {
		utils.FormatInfo("narrative line")
		require.NoError(t, csm.blockProvider(context.Background(), address, BlockReasonExplicitSignal, false, csm.atomicReadCurrentEpoch(), 0, 3, nil))
		csm.validateAndReturnBlockedProviderToValidAddressesList(address, ReleaseHealthProbe)
	})
	require.Nil(t, findLogRecord(records, "narrative line"), "the level still filters plain INFO lines")

	blocked := findLogRecord(records, "provider blocked")
	requireLifecycleEvent(t, blocked, "provider_blocked", "info", address)
	require.Equal(t, address, blocked["address"], "the field text readers use stays")
	require.Equal(t, string(BlockReasonExplicitSignal), blocked["block_reason"])
	require.Equal(t, "consecutiveErrors=3", blocked["detail"])
	require.Contains(t, blocked, "valid_remaining")

	released := findLogRecord(records, "provider released")
	requireLifecycleEvent(t, released, "provider_unblocked", "info", address)
	require.Equal(t, address, released["address"])
	require.Equal(t, string(ReleaseHealthProbe), released["released_by"])
	require.Equal(t, string(BlockReasonExplicitSignal), released["block_reason"])
}

// The first report of an empty pool is the event, at WARN; a repeat for the same pairing
// and reason stays a debug line without it.
func TestLifecycleEvents_PoolEmptyOncePerPairingAtWarn(t *testing.T) {
	csm := CreateConsumerSessionManager()
	release := func() {
		csm.releaseBlockedProvidersIfPoolEmpty(context.Background(), 1,
			&ignoredProviders{providers: map[string]struct{}{}}, 10, spectypes.NOT_APPLICABLE,
			"", nil, nil, 0, 0, "", "", 0, 0)
	}
	records := captureAtWarn(t, func() {
		release()
		release()
	})
	var reports []map[string]any
	for _, record := range records {
		if record["message"] == "provider pool empty" {
			reports = append(reports, record)
		}
	}
	require.Len(t, reports, 1, "the repeat is a debug line, filtered at warn")
	requireLifecycleEvent(t, reports[0], "provider_pool_empty", "warn", "")
	require.Equal(t, "pairing-empty", reports[0]["reason"])
	require.Contains(t, reports[0], "pairing_generation")
}

// lifecycleLines is every provider lifecycle line: its file, its message as the code writes it (with
// * for a part built at run time, the tier), and the event it declares.
var lifecycleLines = []struct{ file, message, event string }{
	{"protocol/routersession/consumer_session_manager.go", "provider blocked", "EventProviderBlocked"},
	{"protocol/routersession/consumer_session_manager.go", "provider released", "EventProviderUnblocked"},
	{"protocol/routersession/consumer_session_manager.go", "Reconnecting provider succeeded returning provider to valid addresses list", "EventProviderReconnected"},
	{"protocol/routersession/consumer_session_manager.go", "Re-blocked provider's probe succeeded, immediately unblocking", "EventProviderEpochRelease"},
	{"protocol/routersession/consumer_session_manager.go", "Re-blocked provider's comprehensive probe succeeded, immediately unblocking", "EventProviderEpochRelease"},
	{"protocol/rpcsmartrouter/spec_reverifier.go", "re-verify: * provider recovered", "EventProviderReverified"},
	{"protocol/rpcsmartrouter/spec_reverifier.go", "re-verify: rebuilding * provider, admitted services changed", "EventProviderReverified"},
	{"protocol/rpcsmartrouter/spec_reverifier.go", "re-verify: active * failed but kept — under demote threshold", "EventProviderReverified"},
	{"protocol/rpcsmartrouter/spec_reverifier.go", "re-verify: demoting active *", "EventProviderReverified"},
}

// Each lifecycle line is written through utils.FormatEvent with its event. The lines this test
// cannot drive (the reconnect loop, the epoch pass, the re-verify pass) are pinned here.
func TestLifecycleEvents_EveryLineIsDeclared(t *testing.T) {
	for i, line := range lifecycleLines {
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join("..", "..", line.file), nil, 0)
		require.NoError(t, err, "tc #%d", i)
		var found int
		ast.Inspect(file, func(node ast.Node) bool {
			call, isCall := node.(*ast.CallExpr)
			if !isCall {
				return true
			}
			selector, isSelector := call.Fun.(*ast.SelectorExpr)
			if !isSelector {
				return true
			}
			for argIndex, arg := range call.Args {
				if messageOf(arg) != line.message {
					continue
				}
				require.Equal(t, "FormatEvent", selector.Sel.Name, "%q in %s, tc #%d", line.message, line.file, i)
				require.Equal(t, 2, argIndex, "the message is FormatEvent's third argument, tc #%d", i)
				require.Contains(t, exprText(call.Args[1]), line.event, "%q declares %s, tc #%d", line.message, line.event, i)
				found++
			}
			return true
		})
		require.Equal(t, 1, found, "%q is written once in %s, tc #%d", line.message, line.file, i)
	}
}

// messageOf is a message argument as the code writes it: a string literal, or a concatenation with
// * for each part that is not one ("re-verify: " + tier.String() + " provider recovered" reads
// "re-verify: * provider recovered").
func messageOf(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind == token.STRING {
			if text, err := strconv.Unquote(e.Value); err == nil {
				return text
			}
		}
	case *ast.BinaryExpr:
		if e.Op == token.ADD {
			left, right := messageOf(e.X), messageOf(e.Y)
			if left == "" || right == "" {
				return ""
			}
			return left + right
		}
	case *ast.CallExpr:
		return "*"
	}
	return ""
}

func exprText(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return exprText(e.X) + "." + e.Sel.Name
	}
	return ""
}
