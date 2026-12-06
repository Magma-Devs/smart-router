package routersession

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// loggedLine is the level and message of one line a router wrote.
type loggedLine struct{ level, message string }

// linesAt runs fn with the router's log level at level and returns every line it writes.
func linesAt(t *testing.T, level string, fn func()) []loggedLine {
	t.Helper()
	utils.SetGlobalLoggingLevel(level)
	defer utils.SetGlobalLoggingLevel(testLogLevel)
	utils.EnableDebugLogBuffer(debugRingCapacity)
	defer utils.DisableDebugLogBuffer()
	utils.ClearDebugLogBuffer()

	fn()

	var lines []loggedLine
	for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, debugRingCapacity) {
		record := map[string]any{}
		require.NoError(t, json.Unmarshal(raw, &record), "%s", raw)
		level, _ := record["level"].(string)
		lines = append(lines, loggedLine{level: level, message: logMessage(record)})
	}
	return lines
}

// levelOf returns the level of the line written with message, or "" when none was.
func levelOf(lines []loggedLine, message string) string {
	for _, line := range lines {
		if line.message == message {
			return line.level
		}
	}
	return ""
}

const (
	backupFallbackLine = "[BackupProviders] Static providers exhausted — entering backup fallback"
	backupSelectedLine = "[BackupProviders] Optimizer selected backup providers"
	holdoffSkipLine    = "rate-limit hold-off: skipping held-off providers"
)

// The backup tier's narrative is debug, and a failure to find a backup builds its error without a
// line: every caller reads that error into a debug line of its own, and a request that fails ends
// in a line of its own (`No Providers For Addon`, relay_end). At the router's default level the
// tier writes nothing; the returned error keeps its text.
func TestBackupTier_WritesNothingAtInfo(t *testing.T) {
	const guid = 6046
	ctx := utils.WithUniqueIdentifier(context.Background(), guid)
	backupTier := func(t *testing.T, csm *ConsumerSessionManager, addon string) (SessionWithProviderMap, error) {
		t.Helper()
		ignored := &ignoredProviders{providers: map[string]struct{}{}, currentEpoch: csm.atomicReadCurrentEpoch()}
		return csm.getValidConsumerSessionsWithProviderFromBackupProviderList(ctx, 1, ignored, 10, servicedBlockNumber, addon, nil, nil, 0, NewUsedProviders(nil))
	}
	cases := []struct {
		name    string
		backups bool
		addon   string
		// wantErr is the returned error's text; empty when a backup is picked.
		wantErr string
		// debug are the lines the call writes at debug, absent at info.
		debug []string
		// keptError is an ERROR line the call still writes: its failure's only warn/error count.
		keptError string
	}{
		{name: "no backup serves the addon", backups: true, addon: "debug", wantErr: "no valid backup providers available {GUID:6046}", debug: []string{backupFallbackLine}},
		{name: "no backup tier", addon: "debug", wantErr: "no backup providers configured {GUID:6046}", debug: []string{backupFallbackLine}, keptError: "no backup providers configured"},
		{name: "a backup is picked", backups: true, debug: []string{backupFallbackLine, backupSelectedLine}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			newCSM := func(t *testing.T) *ConsumerSessionManager {
				var backups []*ConsumerSessionsWithProvider
				if tc.backups {
					backups = append(backups, lcProvider(t, "backup", "http://127.0.0.1:2"))
				}
				return lcCSM(t, []*ConsumerSessionsWithProvider{lcProvider(t, "primary", "http://127.0.0.1:1")}, backups)
			}
			for _, level := range []string{"info", "debug"} {
				csm := newCSM(t)
				var picked SessionWithProviderMap
				var err error
				lines := linesAt(t, level, func() { picked, err = backupTier(t, csm, tc.addon) })
				if tc.wantErr == "" {
					require.NoError(t, err)
					require.Contains(t, picked, "backup")
				} else {
					require.Error(t, err)
					require.Equal(t, tc.wantErr, err.Error(), "the returned error keeps its text at %s", level)
				}
				for _, gone := range []string{
					"[BackupProviders] No eligible backup providers after filtering (all ignored or addon mismatch)",
					"[BackupProviders] Asking optimizer to select from backup candidates",
					"no valid backup providers available",
				} {
					require.Empty(t, levelOf(lines, gone), "%q is not written at %s", gone, level)
				}
				if tc.keptError != "" {
					require.Equal(t, "error", levelOf(lines, tc.keptError), "%q keeps its level at %s", tc.keptError, level)
				}
				if level == "info" {
					var written []loggedLine
					for _, line := range lines {
						// The optimizer's, for a provider it has no data on yet, and the case's kept
						// ERROR line. Each keeps its level: it is its failure's only warn/error count.
						if line.message != "provider data not found, using default" && line.message != tc.keptError {
							written = append(written, line)
						}
					}
					require.Empty(t, written, "the backup tier writes no line at info")
					continue
				}
				for _, message := range tc.debug {
					require.Equal(t, "debug", levelOf(lines, message), "%q is written at debug", message)
				}
			}
		})
	}
}

// A read that skips a held-off provider for a ready one says so at debug: the request is served,
// and relay_end names the provider that served it.
func TestRateLimitHoldoffSkip_IsDebug(t *testing.T) {
	for _, level := range []string{"info", "debug"} {
		csm, reg, _ := filterFixture(t)
		reg.RecordRateLimit(csm.holdoffKey("b"), "url-b", 5*time.Minute)
		var ready []string
		lines := linesAt(t, level, func() {
			ready = csm.filterRateLimitedProviders(context.Background(), []string{"a", "b", "c"}, nil, "", nil, nil)
		})
		require.ElementsMatch(t, []string{"a", "c"}, ready, "the held-off provider is skipped")
		want := map[string]string{"info": "", "debug": "debug"}[level]
		require.Equal(t, want, levelOf(lines, holdoffSkipLine), "the skip line at --log-level %s", level)
	}
}
