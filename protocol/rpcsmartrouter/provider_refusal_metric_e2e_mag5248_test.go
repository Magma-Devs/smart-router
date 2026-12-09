package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// refusalMetricRecorder records every smartrouter_provider_refusals_total increment.
type refusalMetricRecorder struct {
	metrics.NoOpConsumerMetrics
	mu       sync.Mutex
	refusals []string
}

func (r *refusalMetricRecorder) SetProviderRefusalMetric(chainId, apiInterface, providerAddress string, status int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refusals = append(r.refusals, fmt.Sprintf("%s/%s/%s/%d", chainId, apiInterface, providerAddress, status))
}

func (r *refusalMetricRecorder) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.refusals...)
}

// TestJSONRPCRead_AProvidersRefusalIsCountedOnce_MAG5248 sends a read to a JSON-RPC provider that
// refuses the router (HTTP 401, 402 or 403, whatever the body: rulebook class C6, MAG-5248 item 1)
// through the real relay path. The peer serves the read, and the refusal is counted once on
// smartrouter_provider_refusals_total, by provider and status, which the alert that a key is dead
// reads. Another node error, a 500, is not counted there. The counter's other test feeds the relay
// processor a REST result with its node-error flag already set; this one runs the JSON-RPC sender's
// own reading of the reply.
func TestJSONRPCRead_AProvidersRefusalIsCountedOnce_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		reply    refusalReply
		refusals []string
	}{
		{"a 401 with a JSON-RPC error", refusalReply{http.StatusUnauthorized, `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"invalid api key"}}`}, []string{"ETH1/jsonrpc/refuser/401"}},
		{"a 402 with a JSON-RPC result", refusalReply{http.StatusPaymentRequired, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`}, []string{"ETH1/jsonrpc/refuser/402"}},
		{"a 403 page", refusalReply{http.StatusForbidden, `<html>forbidden</html>`}, []string{"ETH1/jsonrpc/refuser/403"}},
		{"a 500 is no refusal", refusalReply{http.StatusInternalServerError, `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			recorder := &refusalMetricRecorder{}
			logs, err := metrics.NewRPCConsumerLogs(recorder, nil, nil)
			require.NoError(t, err)
			hits, server, _ := newScoredRefusalTestServer(t, chainParser, logs, tc.reply, refusalReply{http.StatusOK, refusalPeerAnswer})

			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is served by the peer")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			require.Equal(t, tc.refusals, recorder.recorded())
		})
	}
}
