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

	"github.com/magma-Devs/smart-router/protocol/common"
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

// lifecycleRecords are the lines of one event, in the order they were written.
func lifecycleRecords(records []map[string]any, event string) []map[string]any {
	var matched []map[string]any
	for _, record := range records {
		if record["event"] == event {
			matched = append(matched, record)
		}
	}
	return matched
}

func fieldOf(records []map[string]any, field string) []any {
	values := make([]any, 0, len(records))
	for _, record := range records {
		values = append(values, record[field])
	}
	return values
}

// A release of the whole blocked list writes one provider_unblocked per block it ended, at
// --log-level warn: the pool-empty release, with and without an add-on, and the operator reset. A
// provider that was not blocked, or that the release leaves blocked, writes none, and blocked_count
// counts down to the blocks that still stand.
func TestLifecycleEvents_BulkReleaseAtWarn(t *testing.T) {
	for _, tc := range []struct {
		name         string
		block        []string // of provider0-9; provider0-3 serve "addon" (createPairingList)
		release      func(csm *ConsumerSessionManager)
		route        ReleaseRoute
		released     []string
		stillBlocked int
	}{
		{
			name:     "pool-empty",
			block:    []string{"provider0", "provider1", "provider2", "provider3", "provider4", "provider5", "provider6", "provider7", "provider8", "provider9"},
			release:  func(csm *ConsumerSessionManager) { require.True(t, csm.resetValidAddresses("", nil)) },
			route:    ReleasePoolEmpty,
			released: []string{"provider0", "provider1", "provider2", "provider3", "provider4", "provider5", "provider6", "provider7", "provider8", "provider9"},
		},
		{
			name:         "pool-empty for an add-on",
			block:        []string{"provider0", "provider1", "provider2", "provider3", "provider4"},
			release:      func(csm *ConsumerSessionManager) { require.True(t, csm.resetValidAddresses("addon", nil)) },
			route:        ReleasePoolEmpty,
			released:     []string{"provider0", "provider1", "provider2", "provider3"},
			stillBlocked: 1,
		},
		{
			name:     "operator-reset",
			block:    []string{"provider1", "provider4", "provider7"},
			release:  func(csm *ConsumerSessionManager) { csm.ResetBlockedProviders() },
			route:    ReleaseOperatorReset,
			released: []string{"provider1", "provider4", "provider7"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			csm := CreateConsumerSessionManager()
			require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))

			records := captureAtWarn(t, func() {
				for _, address := range tc.block {
					require.NoError(t, csm.blockProvider(context.Background(), address, BlockReasonAllEndpointsDisabled, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
				}
				tc.release(csm)
			})

			blocked := lifecycleRecords(records, "provider_blocked")
			require.ElementsMatch(t, toAny(tc.block), fieldOf(blocked, "address"))

			unblocked := lifecycleRecords(records, "provider_unblocked")
			require.ElementsMatch(t, toAny(tc.released), fieldOf(unblocked, "address"),
				"one provider_unblocked per block the release ended, and none for any other provider")
			for i, record := range unblocked {
				address, _ := record["address"].(string)
				requireLifecycleEvent(t, record, "provider_unblocked", "info", address)
				require.Equal(t, "provider released", record["message"])
				require.Equal(t, string(tc.route), record["released_by"])
				require.Equal(t, string(BlockReasonAllEndpointsDisabled), record["block_reason"])
				require.Equal(t, "primary", record["scope"])
				require.Contains(t, record, "blocked_for")
				require.Equal(t, strconv.Itoa(tc.stillBlocked+len(unblocked)-1-i), record["blocked_count"],
					"blocked_count is what stands once this provider is back, line #%d", i)
			}
		})
	}
}

func toAny(values []string) []any {
	out := make([]any, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

// The operator reset ends backup blocks and regular blocks in two steps, as /debug/reset-all runs
// them, and each block it ends is one provider_unblocked with the scope of that block.
func TestLifecycleEvents_OperatorResetReleasesBackupsAtWarn(t *testing.T) {
	csm := CreateConsumerSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight,
		createNamedPairingList("regular-a", "regular-b"), createNamedPairingList("backup-c", "backup-d")))

	records := captureAtWarn(t, func() {
		for _, address := range []string{"regular-a", "backup-c", "backup-d"} {
			require.NoError(t, csm.blockProvider(context.Background(), address, BlockReasonAllEndpointsDisabled, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
		}
		csm.ResetTransientFailureState()
		csm.ResetBlockedProviders()
	})

	require.Len(t, lifecycleRecords(records, "provider_blocked"), 3)
	unblocked := lifecycleRecords(records, "provider_unblocked")
	require.Len(t, unblocked, 3, "one provider_unblocked per block the reset ended")
	require.ElementsMatch(t, []any{"backup-c", "backup-d"}, fieldOf(unblocked[:2], "address"))
	require.Equal(t, []any{"backup", "backup", "primary"}, fieldOf(unblocked, "scope"))
	require.Equal(t, "regular-a", unblocked[2]["address"])
	require.Equal(t, []any{"2", "1", "0"}, fieldOf(unblocked, "blocked_count"))
	for _, record := range unblocked {
		address, _ := record["address"].(string)
		requireLifecycleEvent(t, record, "provider_unblocked", "info", address)
		require.Equal(t, string(ReleaseOperatorReset), record["released_by"])
	}
}

// The epoch rebuild drains the blocked list and re-blocks what carries over, so it returns no
// provider to selection and writes no provider_unblocked for the block records it drains.
func TestLifecycleEvents_EpochRebuildWritesNoRelease(t *testing.T) {
	csm := CreateConsumerSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))

	// The drain is driven directly, under the lock, the way UpdateAllProviders runs it: its release
	// pass runs on a goroutine and writes the epoch's own releases.
	records := captureAtWarn(t, func() {
		for _, address := range []string{"provider1", "provider4", "provider7"} {
			require.NoError(t, csm.blockProvider(context.Background(), address, BlockReasonAllEndpointsDisabled, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
		}
		require.Len(t, blockedRecordCount(csm), 3, "the drain has block records to end")
		csm.lock.Lock()
		csm.setValidAddressesToDefaultValue("", nil, context.Background(), ReleaseEpochRebuild)
		csm.lock.Unlock()
	})

	require.Empty(t, blockedRecordCount(csm), "the drain ended every block record")
	require.Len(t, lifecycleRecords(records, "provider_blocked"), 3)
	require.Empty(t, lifecycleRecords(records, "provider_unblocked"))
}

// A blocked address with no block record wrote no provider_blocked, so its release writes no
// provider_unblocked: the plain warning names it instead.
func TestLifecycleEvents_NoBlockRecordWritesNoRelease(t *testing.T) {
	csm := CreateConsumerSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))
	const withoutRecord = "provider3"

	var blocked []string
	records := captureAtWarn(t, func() {
		blocked = append(blocked, csm.validAddresses...) // snapshot: blocking mutates validAddresses
		for _, address := range blocked {
			require.NoError(t, csm.blockProvider(context.Background(), address, BlockReasonAllEndpointsDisabled, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
		}
		csm.lock.Lock()
		delete(csm.blockedProviderRecords, withoutRecord)
		csm.lock.Unlock()
		require.True(t, csm.resetValidAddresses("", nil))
	})

	released := fieldOf(lifecycleRecords(records, "provider_unblocked"), "address")
	require.Len(t, released, len(blocked)-1)
	require.NotContains(t, released, withoutRecord)
	warning := findLogRecord(records, "released a blocked provider that carried no block record")
	require.NotNil(t, warning)
	require.Equal(t, withoutRecord, warning["address"])
}

// A pool that every relay empties again is released again and again. Each release answers blocks
// that were written, one provider_unblocked per provider_blocked, so the releases never outnumber
// the blocks, and a provider's lines alternate from its block.
func TestLifecycleEvents_EmptyingPoolWritesOneReleasePerBlock(t *testing.T) {
	csm := CreateConsumerSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))

	// Every relay fails with a block signal while the urls stay dialable: the 10 providers are
	// blocked one by one, the next request releases them all, and the 35 relays empty the pool 3 times.
	const relays = 35
	records := captureAtWarn(t, func() {
		for i := 0; i < relays; i++ {
			sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "")
			require.NoError(t, err)
			require.Len(t, sessions, 1)
			for _, session := range sessions {
				require.NoError(t, csm.OnSessionFailure(session.Session, BlockProviderError))
			}
		}
	})

	require.Len(t, lifecycleRecords(records, "provider_blocked"), relays)
	unblocked := lifecycleRecords(records, "provider_unblocked")
	require.Len(t, unblocked, 3*numberOfProviders)
	require.Len(t, lifecycleRecords(records, "provider_pool_empty"), 1, "the empty pool is reported once for the pairing")

	standing := map[any]bool{}
	for _, record := range records {
		switch record["event"] {
		case "provider_blocked":
			require.False(t, standing[record["address"]], "%v is blocked once per block", record["address"])
			standing[record["address"]] = true
		case "provider_unblocked":
			require.True(t, standing[record["address"]], "%v is released after its block", record["address"])
			require.Equal(t, string(ReleasePoolEmpty), record["released_by"])
			standing[record["address"]] = false
		}
	}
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
