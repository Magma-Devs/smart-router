package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

const (
	addonRelayTestRequest = `{"jsonrpc":"2.0","method":"debug_traceBlockByHash","params":["0x1111111111111111111111111111111111111111111111111111111111111111"],"id":1}`
	addonRelayTestAnswer  = `{"jsonrpc":"2.0","id":1,"result":[]}`
	addonRelayChainTip    = int64(1000)
)

// lockedLogBuffer is a log sink the relay goroutines write to while the test reads it.
type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// messages returns the message field of every JSON record written so far.
func (b *lockedLogBuffer) messages() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var messages []string
	for _, raw := range bytes.Split(b.buf.Bytes(), []byte("\n")) {
		record := map[string]any{}
		if json.Unmarshal(raw, &record) != nil {
			continue
		}
		message, _ := record["message"].(string)
		messages = append(messages, message)
	}
	return messages
}

// captureRelayLogs records every line the router writes until the test ends. It sets the debug
// level, utils' package default, since an earlier test in the package may have raised it.
func captureRelayLogs(t *testing.T) *lockedLogBuffer {
	t.Helper()
	utils.SetGlobalLoggingLevel("debug")
	logs := &lockedLogBuffer{}
	t.Cleanup(utils.SetStdLogger(zerolog.New(logs)))
	return logs
}

func countMessages(messages []string, want string) int {
	count := 0
	for _, message := range messages {
		if message == want {
			count++
		}
	}
	return count
}

type addonRelayUpstream struct {
	name   string
	addons []string
	tip    int64
}

// newAddonRelayTestServer builds a router over local primaries, each declaring its add-ons and
// holding its tip in the endpoint-tip store, against a chain tip of addonRelayChainTip. Each
// upstream answers every request with addonRelayTestAnswer; hits counts the requests it gets.
func newAddonRelayTestServer(t *testing.T, chainParser chainlib.ChainParser, upstreams []addonRelayUpstream) ([]int64, *RPCSmartRouterServer) {
	t.Helper()
	ctx := context.Background()
	endpointtip.Default().Reset()
	t.Cleanup(endpointtip.Default().Reset)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, rpcEndpoint.ChainID)
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())

	hits := make([]int64, len(upstreams))
	primaries := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i, upstreamCfg := range upstreams {
		counter := &hits[i]
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			atomic.AddInt64(counter, 1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(addonRelayTestAnswer))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL, Addons: upstreamCfg.addons}, 5, "")
		require.NoError(t, err)
		addons := map[string]struct{}{}
		for _, addon := range upstreamCfg.addons {
			addons[addon] = struct{}{}
		}
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, Addons: addons, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider(upstreamCfg.name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		primaries[uint64(i)] = provider
		seedEndpointTip(rpcEndpoint.ChainID, rpcEndpoint.ApiInterface, upstream.URL, upstreamCfg.tip)
	}
	require.NoError(t, csm.UpdateAllProviders(1, primaries, map[uint64]*routersession.ConsumerSessionsWithProvider{}))

	chainState := chainstate.New(rpcEndpoint.ChainID, chainstate.DefaultConfig(12*time.Second))
	chainState.SetLatestBlock(addonRelayChainTip)

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return hits, &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
		chainState:         chainState,
	}
}

// A debug request whose every debug upstream lags the tip past the consistency threshold goes
// through the real send path: selection for the add-on runs dry, the stale fallback reopens the
// lagging upstreams and one of them serves it. The refusal line is not written for it (MAG-5973).
func TestNoProvidersForAddon_RelayServedByStaleFallbackWritesNoRefusal(t *testing.T) {
	rand.InitRandomSeed()
	chainParser := ethJsonRPCParser(t)
	ctx := context.Background()

	protocolMessage := refusalTestProtocolMessage(t, ctx, chainParser, []byte(addonRelayTestRequest))
	require.Equal(t, "debug", chainlib.GetAddon(protocolMessage), "the request needs the debug add-on")
	requestedBlock, _ := protocolMessage.RequestedBlock()
	require.False(t, relaycore.ShouldSkipConsistencyValidation(requestedBlock), "the consistency check applies to the request")

	lag := relaycore.DefaultConsistencyValidationConfig().EndpointLagThreshold + 5
	hits, server := newAddonRelayTestServer(t, chainParser, []addonRelayUpstream{
		{name: "debug-a", addons: []string{"debug"}, tip: addonRelayChainTip - lag},
		{name: "debug-b", addons: []string{"debug"}, tip: addonRelayChainTip - lag},
		{name: "plain", tip: addonRelayChainTip},
	})

	logs := captureRelayLogs(t)

	result, err := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(addonRelayTestRequest))
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotNil(t, result.Reply)
	require.JSONEq(t, addonRelayTestAnswer, string(result.Reply.Data))
	require.Equal(t, int64(1), atomic.LoadInt64(&hits[0])+atomic.LoadInt64(&hits[1]), "one lagging debug upstream serves it")
	require.Zero(t, atomic.LoadInt64(&hits[2]), "an upstream without the add-on is never asked")

	messages := logs.messages()
	require.Equal(t, 1, countMessages(messages, "all selectable providers failed consistency validation; serving from stale fallback"),
		"the request is served by the stale fallback")
	require.Zero(t, countMessages(messages, "No Providers For Addon"))
}

// A debug request with no upstream declaring the add-on has nothing for the fallback to reopen.
// It fails on its add-on, and each task the state machine runs for it writes the refusal line
// once, so a request with a retry writes it twice.
func TestNoProvidersForAddon_RelayWithNoAddonUpstreamWritesTheRefusal(t *testing.T) {
	rand.InitRandomSeed()
	chainParser := ethJsonRPCParser(t)
	ctx := context.Background()

	hits, server := newAddonRelayTestServer(t, chainParser, []addonRelayUpstream{
		{name: "plain-a", tip: addonRelayChainTip},
		{name: "plain-b", tip: addonRelayChainTip},
	})

	logs := captureRelayLogs(t)

	_, err := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(addonRelayTestRequest))
	require.Error(t, err)
	require.Zero(t, atomic.LoadInt64(&hits[0])+atomic.LoadInt64(&hits[1]), "an upstream without the add-on is never asked")
	require.Contains(t, err.Error(), "No Providers For Addon")

	messages := logs.messages()
	tasks := countMessages(messages, "[RPCSmartRouterServer] updating batch")
	require.Positive(t, tasks)
	require.Equal(t, tasks, countMessages(messages, "No Providers For Addon"), "one refusal line per task")
	require.Zero(t, countMessages(messages, "all selectable providers failed consistency validation; serving from stale fallback"))
}
