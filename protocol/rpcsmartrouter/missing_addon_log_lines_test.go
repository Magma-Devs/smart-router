package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// movedByOpenPRs are lines a missing-addon request still writes at info that other open pull
// requests move off it. The test leaves them out, so it passes before and after those merge.
var movedByOpenPRs = map[string]string{
	"🔎 CALCULATING VALID ADDRESSES": "#888",
	"CALCULATION RESULT":            "#888",
}

// A request that needs an add-on no provider serves is in production the busiest failure there
// is. At --log-level info it writes `No Providers For Addon` at ERROR (an alert counts the line),
// once, and its relay_end, and nothing of the backup tier it went through on the way. Selection
// runs twice before the circuit breaker stops the request, and each attempt returns the error; the
// line is written when the request ends on it. The client's error is unchanged.
func TestMissingAddon_WritesNoProvidersForAddonBesideRelayEnd(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	const body = `{"jsonrpc":"2.0","method":"debug_traceTransaction","params":["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"],"id":1}`
	node := func(name string) relayEndNode { return relayEndNode{name, relayEndReply(200, relayEndBalance, 0)} }
	cases := []struct {
		name    string
		backups []relayEndNode
	}{
		{name: "a backup tier that lacks the addon", backups: []relayEndNode{node("node-b")}},
		{name: "no backup tier"},
	}
	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			utils.SetGlobalLoggingLevel("info")
			t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") }) // utils' package default
			utils.EnableDebugLogBuffer(200000)
			t.Cleanup(utils.DisableDebugLogBuffer)
			server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, []relayEndNode{node("node-a")}, tc.backups)

			// The first request of a pairing generation also writes `provider pool empty`, once;
			// the request measured is the steady state, which is every one after it.
			_, err := sendRelayEnd(t, server, uint64(6046_100+index), relayEndShortWait, "", body)
			require.Error(t, err)
			utils.ClearDebugLogBuffer()

			guid := uint64(6046_200 + index)
			_, err = sendRelayEnd(t, server, guid, relayEndShortWait, "", body)
			require.Error(t, err)
			require.Equal(t, "No Providers For Addon ErrMsg: No pairings available. {addon:debug,extensions:[],userIp:,GUID:"+strconv.FormatUint(guid, 10)+"}", err.Error(),
				"the client's error keeps its text")
			var sentence common.RouterSentence
			require.ErrorAs(t, err, &sentence, "the refusal is the router's sentence for the caller")
			require.Equal(t, "No Providers For Addon", sentence.RouterSentence(), "a gRPC client is answered with its sentence alone")

			mine := `"GUID":"` + strconv.FormatUint(guid, 10) + `"`
			relayEnds := 0
			written := map[string]int{}
			for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
				if !strings.Contains(string(raw), mine) {
					continue
				}
				var record struct{ Level, Event, Message, Addon string }
				require.NoError(t, json.Unmarshal(raw, &record), "%s", raw)
				require.NotContains(t, []string{"debug", "trace"}, record.Level, "the ring holds only lines at the router's level")
				if record.Event == "relay_end" {
					relayEnds++
					continue
				}
				if record.Message == "No Providers For Addon" {
					require.Equal(t, "error", record.Level, "the alert counts the line at WARN or ERROR")
					require.Equal(t, "debug", record.Addon, "the line names the add-on")
				}
				if _, elsewhere := movedByOpenPRs[record.Message]; !elsewhere {
					written[record.Message]++
				}
			}
			require.Equal(t, 1, relayEnds, "one relay_end")
			// One line per request, whatever the number of selection attempts: the alert counts requests.
			require.Equal(t, map[string]int{"No Providers For Addon": 1}, written,
				"beside relay_end, the request writes only `No Providers For Addon` at info, once")
		})
	}
}

// A request whose add-on one provider serves, and that provider fails, ends on that provider's
// answer: the client gets the node's error or the router's reply to a failed attempt. The retry
// that follows finds no other provider for the add-on and returns `No Providers For Addon`, but the
// request did not end on it, so it writes no such line: the alert counts requests no provider of
// the add-on answered.
func TestAddonProviderFails_WritesNoNoProvidersForAddon(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	const body = `{"jsonrpc":"2.0","method":"debug_traceTransaction","params":["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"],"id":1}`
	cases := []struct {
		name    string
		handler http.HandlerFunc
		reply   string // the client's reply when the node answered, else ""
		err     string // the client's error when it did not, else ""
	}{
		{name: "a node error", handler: relayEndReply(200, relayEndNodeDown, 0), reply: relayEndNodeDown},
		{name: "an HTTP 500", handler: relayEndReply(500, "oops", 0), err: "failed processing responses from RPC endpoints"},
	}
	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			utils.SetGlobalLoggingLevel("info")
			t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") }) // utils' package default
			utils.EnableDebugLogBuffer(200000)
			t.Cleanup(utils.DisableDebugLogBuffer)

			optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
			rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
			csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
			tracer, _ := relayEndProvider(t, relayEndNode{"node-debug", tc.handler})
			tracer.Endpoints[0].Addons = map[string]struct{}{"debug": {}}
			plain, _ := relayEndProvider(t, relayEndNode{"node-plain", relayEndReply(200, relayEndBalance, 0)})
			require.NoError(t, csm.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: tracer, 1: plain}, nil))
			csm.SetConfiguredProviderNames([]string{"node-debug", "node-plain"})
			logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			server := &RPCSmartRouterServer{listenEndpoint: rpcEndpoint, chainParser: eth, consistencyConfig: relaycore.DefaultConsistencyValidationConfig(), sessionManager: csm, rpcSmartRouterLogs: logs}

			guid := uint64(6074_100 + index)
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body)
			if tc.reply != "" {
				require.NoError(t, err)
				require.JSONEq(t, tc.reply, string(result.Reply.Data), "the client gets the node's answer")
			} else {
				require.ErrorContains(t, err, tc.err, "the client gets the failed attempt's error")
				require.NotContains(t, err.Error(), "No Providers For Addon")
			}

			mine := `"GUID":"` + strconv.FormatUint(guid, 10) + `"`
			retried := false
			for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
				if !strings.Contains(string(raw), mine) {
					continue
				}
				var record struct {
					Event, Message string
					StopReason     string `json:"stop_reason"`
				}
				require.NoError(t, json.Unmarshal(raw, &record), "%s", raw)
				require.NotEqual(t, "No Providers For Addon", record.Message, "the request ended on the provider's answer: %s", raw)
				// The circuit breaker's own line is debug; relay_end records its stop at every level.
				if record.Event == "relay_end" && record.StopReason == "AllProvidersExhausted" {
					retried = true
				}
			}
			require.True(t, retried, "the retry after the failure found no provider for the add-on")
		})
	}
}

// A request without an add-on whose primary and backup both answer with a node error reaches the
// backup tier with every backup already tried. The tier's `no valid backup providers available`
// is read into a debug line, and the failure is in the request's relay_end, as a node_error that
// stopped on AllProvidersExhausted, which smartrouter_relay_errors counts.
func TestBackupTierExhausted_RequestWithoutAddonIsCountedFromRelayEnd(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	utils.SetGlobalLoggingLevel("debug")
	utils.EnableDebugLogBuffer(200000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	down := func(name string) relayEndNode { return relayEndNode{name, relayEndReply(200, relayEndNodeDown, 0)} }
	server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, []relayEndNode{down("node-a")}, []relayEndNode{down("node-b")})

	const guid = uint64(6046_300)
	_, _ = sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead)

	mine := `"GUID":"` + strconv.FormatUint(guid, 10) + `"`
	reachedTier := false
	relayEnds := 0
	warnOrError := map[string]int{}
	for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		if !strings.Contains(string(raw), mine) {
			continue
		}
		var record struct {
			Level, Event, Message, Error, Outcome string
			StopReason                            string `json:"stop_reason"`
		}
		require.NoError(t, json.Unmarshal(raw, &record), "%s", raw)
		if record.Level == "debug" && strings.HasPrefix(record.Error, "no valid backup providers available") {
			reachedTier = true
		}
		if record.Event == "relay_end" {
			relayEnds++
			require.Equal(t, relayOutcomeNodeError, record.Outcome, "relay_end's outcome")
			require.Equal(t, "AllProvidersExhausted", record.StopReason, "relay_end's stop_reason")
			continue
		}
		if record.Level == "warn" || record.Level == "error" {
			warnOrError[record.Message]++
		}
	}
	require.True(t, reachedTier, "the request reaches the backup tier with no backup left")
	require.NotContains(t, warnOrError, "no valid backup providers available", "the tier's error is returned without a line")
	require.Equal(t, 1, relayEnds, "the failure is in the request's one relay_end")
}
