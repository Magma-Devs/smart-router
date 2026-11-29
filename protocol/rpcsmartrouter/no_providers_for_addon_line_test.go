package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

const noProvidersForAddonLine = "No Providers For Addon"

// countNoProvidersForAddonLines counts the error lines the missing add-on alert counts.
func countNoProvidersForAddonLines() int {
	count := 0
	for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 1000) {
		record := map[string]any{}
		if json.Unmarshal(raw, &record) != nil {
			continue
		}
		if record["message"] == noProvidersForAddonLine && record["level"] == "error" {
			count++
		}
	}
	return count
}

// The line is what an alert counts to say "callers ask for an add-on no provider here serves".
// It must be written for a request that found no provider at all, and not for one that only ran
// out of further providers while its own attempts were still out (MAG-5843). The caller gets the
// same error in every case.
func TestNoProvidersForAddonLine(t *testing.T) {
	dispatchTo := func(up *routersession.UsedProviders, providers ...string) {
		sessions := routersession.ConsumerSessionsMap{}
		for _, provider := range providers {
			sessions[provider] = &routersession.SessionInfo{}
		}
		up.AddUsed(sessions, nil)
	}

	cases := []struct {
		name      string
		prepare   func(up *routersession.UsedProviders)
		wantLines int
	}{
		{
			name:      "no provider can take the add-on: nothing sent, nothing passed over",
			prepare:   func(*routersession.UsedProviders) {},
			wantLines: 1,
		},
		{
			name: "the add-on's providers are still in flight when a later round asks for one more",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "primary")
				dispatchTo(up, "backup")
			},
			wantLines: 0,
		},
		{
			name: "the only provider answered, and the retry finds nobody else",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "primary")
				up.RemoveUsed("primary", routersession.NewRouterKey(nil), nil)
			},
			wantLines: 0,
		},
		{
			name: "no primary serves it and the one backup is still in flight",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "backup")
			},
			wantLines: 0,
		},
		{
			name: "every provider was passed over for lag, before the stale fallback",
			prepare: func(up *routersession.UsedProviders) {
				up.RecordConsistencySkip("primary", 12, 10)
				up.RecordConsistencySkip("backup", 24, 10)
			},
			wantLines: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			utils.EnableDebugLogBuffer(1000)
			t.Cleanup(utils.DisableDebugLogBuffer)
			utils.ClearDebugLogBuffer()

			usedProviders := routersession.NewUsedProviders(nil)
			tc.prepare(usedProviders)

			err := noProvidersForAddonError(context.Background(), routersession.PairingListEmptyError, usedProviders, "debug", []*spectypes.Extension{}, "1.2.3.4")

			require.ErrorIs(t, err, routersession.PairingListEmptyError, "the state machine keys on the sentinel")
			require.Contains(t, err.Error(), noProvidersForAddonLine, "the caller reads the same error with or without the line")
			require.Contains(t, err.Error(), "addon:debug")
			require.Equal(t, tc.wantLines, countNoProvidersForAddonLines())
		})
	}
}
