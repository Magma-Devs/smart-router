package rpcsmartrouter

import (
	"errors"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

// A read its first upstream answered gets the attempt the pairing makes of it, for every shape that
// takes the short cut and for those beside it that do not, and allocates less for it.
func TestRelayEndAttemptsOf_OneAnsweredReadIsThePairedAttempt(t *testing.T) {
	start := time.Now()
	reply := &pairingtypes.RelayReply{Data: []byte(`{"result":"0x1"}`)}
	answered := func(provider string) common.RelayResult {
		return common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: provider}, Reply: reply, AttemptLatency: 42 * time.Millisecond, StatusCode: 200}
	}
	cacheHit := common.RelayResult{Reply: reply, CacheLookup: common.CacheLookupReport{ServedTier: common.CacheTierSecondary}}
	nodeError := relaycore.RelayError{
		Err: errors.New("execution reverted"), RouterError: common.RouterErrorUnknown,
		Response: &relaycore.RelayResponse{RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "node-b"}}},
	}

	protocolError := relaycore.RelayError{
		Err: errors.New("dial tcp: connection refused"), ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"}, RouterError: common.RouterErrorConnectionRefused,
		Response: &relaycore.RelayResponse{},
	}

	for _, tc := range []struct {
		name           string
		dispatched     []routersession.Dispatch
		successes      []common.RelayResult
		nodeErrors     []relaycore.RelayError
		protocolErrors []relaycore.RelayError
		ranOutOfRoad   bool
		attempts       int
	}{
		{"sent and answered", []routersession.Dispatch{{Provider: "node-a", Batch: 0, At: start.Add(3 * time.Millisecond)}}, []common.RelayResult{answered("node-a")}, nil, nil, false, 1},
		{"a stale fallback", []routersession.Dispatch{{Provider: "node-a", Batch: 2, At: start.Add(time.Millisecond), StaleFallback: true}}, []common.RelayResult{answered("node-a")}, nil, nil, false, 1},
		{"sent before the start", []routersession.Dispatch{{Provider: "node-a", At: start.Add(-time.Millisecond)}}, []common.RelayResult{answered("node-a")}, nil, nil, true, 1},
		{"no dispatch", nil, []common.RelayResult{answered("node-a")}, nil, nil, false, 1},
		{"a cache hit", nil, []common.RelayResult{cacheHit}, nil, nil, false, 1},
		{"a cache hit beside a dispatch", []routersession.Dispatch{{Provider: "node-a", At: start}}, []common.RelayResult{cacheHit}, nil, nil, false, 2},
		{"answered by another upstream", []routersession.Dispatch{{Provider: "node-a", At: start}}, []common.RelayResult{answered("node-b")}, nil, nil, false, 2},
		{"answered by another, out of road", []routersession.Dispatch{{Provider: "node-a", At: start}}, []common.RelayResult{answered("node-b")}, nil, nil, true, 2},
		{"answered beside a node error", []routersession.Dispatch{{Provider: "node-a", At: start}}, []common.RelayResult{answered("node-a")}, []relaycore.RelayError{nodeError}, nil, false, 2},
		{"answered beside a transport error", []routersession.Dispatch{{Provider: "node-a", At: start}}, []common.RelayResult{answered("node-a")}, nil, []relaycore.RelayError{protocolError}, false, 2},
		{"two dispatches", []routersession.Dispatch{{Provider: "node-a", At: start}, {Provider: "node-a", Batch: 1, At: start}}, []common.RelayResult{answered("node-a")}, nil, nil, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := relayEndAttemptsPaired(tc.dispatched, start, tc.successes, tc.nodeErrors, tc.protocolErrors, tc.ranOutOfRoad, nil)
			got := relayEndAttemptsOf(tc.dispatched, start, tc.successes, tc.nodeErrors, tc.protocolErrors, tc.ranOutOfRoad, nil)
			require.Len(t, want, tc.attempts)
			require.Equal(t, want, got)
		})
	}

	dispatched := []routersession.Dispatch{{Provider: "node-a", At: start}}
	successes := []common.RelayResult{answered("node-a")}
	var sink relayEndAttempts
	short := testing.AllocsPerRun(200, func() { sink = relayEndAttemptsOf(dispatched, start, successes, nil, nil, false, nil) })
	paired := testing.AllocsPerRun(200, func() { sink = relayEndAttemptsPaired(dispatched, start, successes, nil, nil, false, nil) })
	require.NotEmpty(t, sink)
	require.Less(t, short, paired, "the short cut builds no index")
}
