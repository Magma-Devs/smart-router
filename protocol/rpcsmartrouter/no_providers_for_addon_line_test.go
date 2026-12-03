package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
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
			name: "the only provider answered with a node error, and the retry finds nobody else",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "primary")
				up.RemoveUsed("primary", routersession.NewRouterKey(nil), nil)
			},
			wantLines: 1,
		},
		{
			name: "the only provider is down: its attempt failed, and the retry finds nobody else",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "primary")
				up.RemoveUsed("primary", routersession.NewRouterKey(nil), errors.New("HTTP 503 Service Unavailable"))
			},
			wantLines: 1,
		},
		{
			name: "the primary and the backup both failed, and the retry finds nobody else",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "primary")
				dispatchTo(up, "backup")
				up.RemoveUsed("primary", routersession.NewRouterKey(nil), errors.New("HTTP 429 Too Many Requests"))
				up.RemoveUsed("backup", routersession.NewRouterKey(nil), errors.New("HTTP 503 Service Unavailable"))
			},
			wantLines: 1,
		},
		{
			name: "one provider failed, the other is still in flight",
			prepare: func(up *routersession.UsedProviders) {
				dispatchTo(up, "primary")
				dispatchTo(up, "backup")
				up.RemoveUsed("primary", routersession.NewRouterKey(nil), errors.New("HTTP 503 Service Unavailable"))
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

// A cross-validated add-on request for a block height (MAG-2786) sets aside, inside selection, every
// provider known to be below that block. When those are all the add-on's providers, selection comes
// back empty with nothing sent and nothing passed over by the consistency check. The add-on has
// providers, they are only behind, so the line must not be written. The caller gets
// insufficient-capacity as before (MAG-5843).
//
// A cross-validated request for an add-on no provider serves never reaches the line: the capacity
// check refuses it first ("requested cross-validation maxParticipants exceeds available candidate
// endpoints"). A missing add-on writes the line on a plain request, which TestNoProvidersForAddonLine
// and TestGetSessions_RequiredBlockRecordsOnlyAddonProvidersSetAside cover.
func TestNoProvidersForAddonLine_CrossValidatedBlockBelowTheAddonProviders(t *testing.T) {
	const (
		requested = 1000
		behind    = 940
	)
	params := fmt.Sprintf(`["0x%x",{"tracer":"callTracer"}]`, requested)
	debug := []string{"debug"}
	otherMethod := []string{"debug_traceTransaction"}

	// relayEndSkipReasons returns, by upstream, the reason the request's relay_end line gives for
	// passing it over.
	relayEndSkipReasons := func(t *testing.T) map[string]string {
		t.Helper()
		reasons := map[string]string{}
		for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 100000) {
			record := struct {
				Message string `json:"message"`
				Skipped []struct {
					Upstream string `json:"upstream"`
					Reason   string `json:"reason"`
				} `json:"skipped"`
			}{}
			if json.Unmarshal(raw, &record) != nil || record.Message != "relay_end" {
				continue
			}
			for _, skip := range record.Skipped {
				reasons[skip.Upstream] = skip.Reason
			}
		}
		return reasons
	}

	for _, tc := range []struct {
		name      string
		upstreams []requiredBlockUpstream
		addons    map[string][]string
		methods   map[string][]string
		wantLines int
		wantSkips map[string]string
		wantOK    bool
	}{
		{
			// The review's case: the add-on's providers exist and are behind the block.
			name: "every debug provider is below the block, a base-only provider holds it",
			upstreams: []requiredBlockUpstream{
				{"debug-1", behind, requiredBlockNull},
				{"debug-2", behind, requiredBlockNull},
				{"debug-3", behind, requiredBlockNull},
				{"base-only", requested, requiredBlockData},
			},
			addons:    map[string][]string{"debug-1": debug, "debug-2": debug, "debug-3": debug},
			wantLines: 0,
			wantSkips: map[string]string{"debug-1": "below-requested-block", "debug-2": "below-requested-block", "debug-3": "below-requested-block"},
		},
		{
			name: "control: the debug providers hold the block",
			upstreams: []requiredBlockUpstream{
				{"debug-1", requested, requiredBlockData},
				{"debug-2", requested, requiredBlockData},
				{"debug-3", requested, requiredBlockData},
				{"base-only", requested, requiredBlockData},
			},
			addons:    map[string][]string{"debug-1": debug, "debug-2": debug, "debug-3": debug},
			wantLines: 0,
			wantSkips: map[string]string{},
			wantOK:    true,
		},
		{
			// A base-only provider below the block is set aside too, but height is not why it was not
			// asked: it has no debug. It is not on the record.
			name: "a base-only provider below the block is not on the record",
			upstreams: []requiredBlockUpstream{
				{"debug-1", behind, requiredBlockNull},
				{"debug-2", behind, requiredBlockNull},
				{"debug-3", behind, requiredBlockNull},
				{"base-behind", behind, requiredBlockNull},
			},
			addons:    map[string][]string{"debug-1": debug, "debug-2": debug, "debug-3": debug},
			wantLines: 0,
			wantSkips: map[string]string{"debug-1": "below-requested-block", "debug-2": "below-requested-block", "debug-3": "below-requested-block"},
		},
		{
			// Every provider has debug, on a url restricted to another method. No url can take the
			// request, so the add-on is missing for it, below the block or not: the line is written.
			name: "the debug urls are restricted to another method and below the block",
			upstreams: []requiredBlockUpstream{
				{"debug-1", behind, requiredBlockNull},
				{"debug-2", behind, requiredBlockNull},
				{"debug-3", behind, requiredBlockNull},
			},
			addons:    map[string][]string{"debug-1": debug, "debug-2": debug, "debug-3": debug},
			methods:   map[string][]string{"debug-1": otherMethod, "debug-2": otherMethod, "debug-3": otherMethod},
			wantLines: 1,
			wantSkips: map[string]string{},
		},
		{
			name: "control: the debug urls are restricted to another method and hold the block",
			upstreams: []requiredBlockUpstream{
				{"debug-1", requested, requiredBlockData},
				{"debug-2", requested, requiredBlockData},
				{"debug-3", requested, requiredBlockData},
			},
			addons:    map[string][]string{"debug-1": debug, "debug-2": debug, "debug-3": debug},
			methods:   map[string][]string{"debug-1": otherMethod, "debug-2": otherMethod, "debug-3": otherMethod},
			wantLines: 1,
			wantSkips: map[string]string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			utils.EnableDebugLogBuffer(100000)
			t.Cleanup(utils.DisableDebugLogBuffer)
			utils.ClearDebugLogBuffer()

			hits, result, err := sendRequiredBlockRequestWithAddons(t, "debug_traceBlockByNumber", params, 0, tc.upstreams, nil, tc.addons, tc.methods)

			if tc.wantOK {
				require.NoError(t, err)
				require.Equal(t, "success", pinOverrideReplyHeader(result, common.CROSS_VALIDATION_STATUS_HEADER_NAME))
			} else {
				require.Error(t, err)
				require.NotNil(t, result)
				require.Equal(t, common.CrossValidationReasonInsufficientCapacity, result.CrossValidationFailureReason, "the caller's answer does not change")
				for _, upstream := range tc.upstreams {
					require.Zero(t, hits[upstream.name].Load(), "%s was asked although nothing could serve the request", upstream.name)
				}
			}
			require.Equal(t, tc.wantLines, countNoProvidersForAddonLines())
			require.Eventually(t, func() bool {
				reasons := relayEndSkipReasons(t)
				return len(reasons) == len(tc.wantSkips) && fmt.Sprint(reasons) == fmt.Sprint(tc.wantSkips)
			}, 5*time.Second, 20*time.Millisecond, "relay_end skipped: got %v, want %v", relayEndSkipReasons(t), tc.wantSkips)
		})
	}
}
