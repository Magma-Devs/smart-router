package rpcsmartrouter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/qos"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The reading of a budget cut is one function (budgetCutCounts), but each reader gets its inputs at its
// own call site: the dispatcher fixes, from the dispatch's clock, whether the attempts' window runs past
// the budget, and hands that to the attempt, to its result and to its dispatch record. Tests of the
// function prove none of that wiring, so this drives the real dispatcher with an upstream that never
// answers, ends the request on its budget, and reads every place the cut is counted: endpoint
// health, the session's release, the per-endpoint metric, the protocol-error count, and relay_end's
// attempt, while it is still out and once it has come back (MAG-6428). The budget's end cuts a write's
// delivery a linger later, and a deciding attempt that runs on past its read not at all, so the
// dispatcher reads each of those against its own cut (attemptCutClock).
func TestSendRelayToDirectEndpoints_EveryReaderTakesTheSameReadingOfABudgetCut(t *testing.T) {
	const provider = "provider@budget-cut-readers"
	for _, tc := range []struct {
		name string
		// selection is the request's; the zero value is a read's.
		selection relaycore.Selection
		// deciding sends the attempt as a read's deciding attempt, which runs on past its read
		// (decidingAttemptContext): only the router's end cuts it.
		deciding bool
		// clock is the dispatch's, for an attempt window of the given length.
		clock       func(window time.Duration) relaycore.RelayStateSendInstructions
		wantCounted bool
	}{
		{
			name: "silent through its whole window, which ended with the budget",
			clock: func(window time.Duration) relaycore.RelayStateSendInstructions {
				starts := time.Now()
				return relaycore.RelayStateSendInstructions{WindowStarts: starts, BudgetEnds: starts.Add(window)}
			},
			wantCounted: true,
		},
		{
			name: "cut by the budget before its window ran out",
			clock: func(window time.Duration) relaycore.RelayStateSendInstructions {
				starts := time.Now()
				return relaycore.RelayStateSendInstructions{WindowStarts: starts, BudgetEnds: starts.Add(window / 2)}
			},
			wantCounted: false,
		},
		{
			name: "no clock on the dispatch: read as it always was",
			clock: func(time.Duration) relaycore.RelayStateSendInstructions {
				return relaycore.RelayStateSendInstructions{}
			},
			wantCounted: true,
		},
		{
			name:      "a write's delivery, cut a linger after the budget, with its whole window before the cut",
			selection: relaycore.Stateful,
			clock: func(window time.Duration) relaycore.RelayStateSendInstructions {
				starts := time.Now()
				// The window runs past the budget's end, not past the cut a linger later.
				return relaycore.RelayStateSendInstructions{WindowStarts: starts, BudgetEnds: starts.Add(window - statefulDeliveryLinger/2)}
			},
			wantCounted: true,
		},
		{
			name:     "a deciding attempt that runs on past its read: the budget's end does not cut it",
			deciding: true,
			clock: func(window time.Duration) relaycore.RelayStateSendInstructions {
				starts := time.Now()
				return relaycore.RelayStateSendInstructions{WindowStarts: starts, BudgetEnds: starts.Add(window / 2)}
			},
			wantCounted: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			// Never answers, so the only thing that can end its relay is the request's end.
			arrived := make(chan struct{}, 1)
			release := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrived <- struct{}{}
				<-release
			}))
			defer upstream.Close()
			defer close(release)

			chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(
				ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }),
				nil, "../../", nil)
			if closeServer != nil {
				defer closeServer()
			}
			require.NoError(t, err)

			const restPath = "/cosmos/base/tendermint/v1beta1/blocks/latest"
			chainMsg, err := chainParser.ParseMsg(restPath, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			require.NoError(t, err)
			relayData := relayprotocol.NewRelayData(ctx, http.MethodGet, restPath, nil, 0, spectypes.LATEST_BLOCK, "rest",
				chainMsg.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
			protocolMsg := chainlib.NewProtocolMessage(chainMsg, nil, relayData, "test", "1.2.3.4")

			endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL}
			directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
			require.NoError(t, err)
			session := &routersession.SingleConsumerSession{
				Parent: &routersession.ConsumerSessionsWithProvider{PublicAddress: provider, Endpoints: []*routersession.Endpoint{endpoint}},
				Connection: &routersession.DirectRPCSessionConnection{
					DirectConnection: directConn,
					EndpointAddress:  upstream.URL,
					Endpoint:         endpoint,
				},
				QoSManager: qos.NewQoSManager(),
			}
			_, ok := session.TryUseSession()
			require.True(t, ok, "setup: failed to lock session")

			usedProviders := routersession.NewUsedProviders(nil)
			sessions := routersession.ConsumerSessionsMap{provider: &routersession.SessionInfo{Session: session}}
			usedProviders.AddUsed(sessions, nil)
			require.NoError(t, session.SetUsageForSession(0, nil, usedProviders, routersession.NewRouterKey(nil)))

			relayProcessor := relaycore.NewRelayProcessor(ctx, nil, hubRESTMetrics, hubRESTMetrics,
				&selectionStateMachine{
					budgetCallSiteStateMachine: budgetCallSiteStateMachine{usedProviders: usedProviders, protocolMessage: protocolMsg},
					selection:                  tc.selection,
				})
			// Set before the cut, as ProcessRelaySend sets it before the deferred cancel that ends the
			// request's attempts.
			relayProcessor.SetStopReason(relaycore.StopReasonProcessingTimeout)

			rpcEndpoint := &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: "rest"}
			rpcss := &RPCSmartRouterServer{
				listenEndpoint:    rpcEndpoint,
				chainParser:       chainParser,
				consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
				sessionManager: routersession.NewConsumerSessionManager(rpcEndpoint,
					provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
					nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage()),
				relayErrors:                relaycore.NewRelayErrorTally(),
				smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
			}
			serveCtx, endRouter := context.WithCancel(ctx)
			defer endRouter()
			rpcss.serveCtx = serveCtx
			window, _ := rpcss.attemptClocks(protocolMsg)
			const outFor = 100 * time.Millisecond
			require.Greater(t, window, 2*outFor,
				"setup: the attempt must be cut well inside its own window, so that only the budget's reading can count it")
			erroredBefore := endpointOutcomeCount(t, "rpc_endpoint_total_errored", provider)
			cancelledBefore := endpointOutcomeCount(t, "rpc_endpoint_total_cancelled", provider)

			start := time.Now()
			dispatchCtx := withRequestClock(ctx, tc.clock(window))
			if tc.deciding {
				dispatchCtx = withDecidingDispatch(dispatchCtx)
			}
			relayCtx, cut := context.WithCancel(dispatchCtx)
			defer cut()
			require.NoError(t, rpcss.sendRelayToDirectEndpoints(relayCtx, sessions, protocolMsg, relayProcessor, nil, nil, common.CacheLookupReport{}))
			select {
			case <-arrived:
			case <-time.After(5 * time.Second):
				t.Fatal("the attempt never reached the upstream")
			}

			wantOutcome := attemptOutcomeCancelled
			if tc.wantCounted {
				wantOutcome = attemptOutcomeTimeout
			}
			errBudget := errors.New("the request's budget ran out")
			stillOut := rpcss.buildRelayEnd(ctx, relayEndInput{protocolMessage: protocolMsg, processor: relayProcessor, err: errBudget, cause: errBudget, start: start}).attempts
			require.Len(t, stillOut, 1)
			require.Equal(t, wantOutcome, stillOut[0].outcome, "relay_end, with the attempt still out")

			time.Sleep(outFor)
			cut() // the request's end, as ProcessRelaySend's deferred cancel
			if tc.deciding {
				endRouter() // the one cut a deciding attempt that ran on past its read gets
			}
			waitCtx, cancelWait := context.WithTimeout(ctx, 3*statefulDeliveryLinger)
			defer cancelWait()
			relayProcessor.WaitForResults(waitCtx)

			_, _, protocolErrors := relayProcessor.GetResultsData()
			require.Len(t, protocolErrors, 1, "setup: the cut attempt came back as a protocol error")
			cameBack := rpcss.buildRelayEnd(ctx, relayEndInput{protocolMessage: protocolMsg, processor: relayProcessor, err: errBudget, cause: errBudget, start: start}).attempts
			require.Len(t, cameBack, 1)
			require.Equal(t, wantOutcome, cameBack[0].outcome, "relay_end, once the attempt came back")

			wantCounts := uint64(0)
			if tc.wantCounted {
				wantCounts = 1
			}
			require.Equal(t, wantCounts, endpoint.ConnectionRefusalCount(), "endpoint health")
			require.Equal(t, tc.wantCounted, len(session.ConsecutiveErrors) > 0, "the session's release")
			errored := endpointOutcomeCount(t, "rpc_endpoint_total_errored", provider) - erroredBefore
			cancelled := endpointOutcomeCount(t, "rpc_endpoint_total_cancelled", provider) - cancelledBefore
			if tc.wantCounted {
				require.Equal(t, []float64{1, 0}, []float64{errored, cancelled}, "the per-endpoint metric: an error")
			} else {
				require.Equal(t, []float64{0, 1}, []float64{errored, cancelled}, "the per-endpoint metric: cancelled")
			}
			var protocolErrorCount uint64
			for _, row := range rpcss.relayErrors.Counts() {
				if row.ProviderAddress == provider {
					protocolErrorCount += row.ProtocolErrors
				}
			}
			require.Equal(t, wantCounts, protocolErrorCount, "the protocol-error count")
		})
	}
}

// endpointOutcomeCount sums the per-endpoint relay counter name (rpc_endpoint_total_errored or
// rpc_endpoint_total_cancelled) for endpointID on the COSMOSHUB spec. The default registry keeps
// counting across tests, so callers compare a before and an after.
func endpointOutcomeCount(t *testing.T, name, endpointID string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["spec"] == "COSMOSHUB" && labels["endpoint_id"] == endpointID {
				total += metric.GetCounter().GetValue()
			}
		}
	}
	return total
}
