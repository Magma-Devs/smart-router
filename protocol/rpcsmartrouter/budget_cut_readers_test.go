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

// A budget cut is read by one rule: a copy still silent when the router timeout ends is a timeout
// for its endpoint (rulebook Part I R-Q), as the request's stop reason says (requestRanOutOfRoad).
// Each reader reads it at its own call site, so this drives the real dispatcher with an upstream that
// never answers, ends the request on its budget, and reads every place the cut is counted: endpoint
// health, the session's release, the per-endpoint metric, the protocol-error count, and relay_end's
// attempt, while it is still out and once it has come back. The budget the dispatch carries changes
// none of that. It decides only whether the copy leaves at all: one that would leave once the budget
// has ended, or with less than one attempt window of it left, is not sent (MAG-6428). Its endpoint is
// never asked, its session goes back unused, and no reader has an attempt to count.
func TestSendRelayToDirectEndpoints_EveryReaderTakesTheSameReadingOfABudgetCut(t *testing.T) {
	const provider = "provider@budget-cut-readers"
	for _, tc := range []struct {
		name string
		// selection is the request's; the zero value is a read's.
		selection relaycore.Selection
		// deciding sends the attempt as a read's deciding attempt, which runs on past its read
		// (decidingAttemptContext): only the router's end cuts it.
		deciding bool
		// budget is the request's budget the dispatch carries, read as the test sends; nil carries
		// none.
		budget   func() requestBudget
		wantSent bool
	}{
		{
			name: "sent with its whole window inside the budget, and still silent when the budget ran out",
			budget: func() requestBudget {
				return requestBudget{ends: time.Now().Add(2 * time.Hour), sendBy: time.Now().Add(time.Hour)}
			},
			wantSent: true,
		},
		{
			name:     "no budget on the dispatch: read as it always was",
			wantSent: true,
		},
		{
			name:   "a read's copy that would leave once the budget had ended",
			budget: func() requestBudget { return requestBudget{ends: time.Now().Add(-time.Millisecond)} },
		},
		{
			name: "a copy that would leave with less than one attempt window of the budget left",
			budget: func() requestBudget {
				return requestBudget{ends: time.Now().Add(time.Hour), sendBy: time.Now().Add(-time.Millisecond)}
			},
		},
		{
			name:      "a write's delivery that would leave once the budget had ended",
			selection: relaycore.Stateful,
			budget:    func() requestBudget { return requestBudget{ends: time.Now().Add(-time.Millisecond)} },
		},
		{
			name:     "a deciding attempt that would leave once the budget had ended",
			deciding: true,
			budget:   func() requestBudget { return requestBudget{ends: time.Now().Add(-time.Millisecond)} },
		},
		{
			name:      "a cross-validated request's copies that would leave once the budget had ended",
			selection: relaycore.CrossValidation,
			budget:    func() requestBudget { return requestBudget{ends: time.Now().Add(-time.Millisecond)} },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			// Never answers, so the only thing that can end its relay is the request's end.
			arrived := make(chan struct{}, 2)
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

			var crossValidation *common.CrossValidationParams
			if tc.selection == relaycore.CrossValidation {
				crossValidation = &common.CrossValidationParams{MaxParticipants: 1, AgreementThreshold: 1, MinGroups: 1}
			}
			relayProcessor := relaycore.NewRelayProcessor(ctx, crossValidation, hubRESTMetrics, hubRESTMetrics,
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
			dispatchCtx := ctx
			if tc.budget != nil {
				dispatchCtx = withRequestBudget(ctx, tc.budget())
			}
			if tc.deciding {
				dispatchCtx = withDecidingDispatch(dispatchCtx)
			}
			if tc.selection == relaycore.CrossValidation {
				// As session selection records it, before the copies would leave.
				relayProcessor.SetCrossValidationQueriedProviders([]string{provider})
			}
			relayCtx, cut := context.WithCancel(dispatchCtx)
			defer cut()
			sendErr := rpcss.sendRelayToDirectEndpoints(relayCtx, sessions, protocolMsg, relayProcessor, nil, nil, common.CacheLookupReport{})
			errBudget := errors.New("the request's budget ran out")
			if !tc.wantSent {
				require.ErrorIs(t, sendErr, relaycore.ErrNoWindowLeft, "the dispatcher reports that no copy was sent")
				select {
				case <-arrived:
					t.Fatal("a copy reached the upstream")
				case <-time.After(300 * time.Millisecond):
				}
				require.Zero(t, usedProviders.CurrentlyUsed(), "its session went back unused")
				require.Empty(t, usedProviders.Dispatches(), "no attempt is listed")
				_, sessionFree := session.TryUseSession()
				require.True(t, sessionFree, "the session is free again")
				require.Empty(t, rpcss.buildRelayEnd(ctx, relayEndInput{protocolMessage: protocolMsg, processor: relayProcessor, err: errBudget, cause: errBudget, start: start}).attempts,
					"relay_end lists no attempt")
				require.Empty(t, relayProcessor.GetCrossValidationQueriedProviders(), "no provider was queried")
				require.Zero(t, endpoint.ConnectionRefusalCount(), "endpoint health")
				require.Empty(t, session.ConsecutiveErrors, "the session's release")
				require.Equal(t, []float64{0, 0}, []float64{
					endpointOutcomeCount(t, "rpc_endpoint_total_errored", provider) - erroredBefore,
					endpointOutcomeCount(t, "rpc_endpoint_total_cancelled", provider) - cancelledBefore,
				}, "the per-endpoint metric")
				require.Empty(t, rpcss.relayErrors.Counts(), "the protocol-error count")
				return
			}
			require.NoError(t, sendErr)
			select {
			case <-arrived:
			case <-time.After(5 * time.Second):
				t.Fatal("the attempt never reached the upstream")
			}

			const wantOutcome = attemptOutcomeTimeout
			stillOut := rpcss.buildRelayEnd(ctx, relayEndInput{protocolMessage: protocolMsg, processor: relayProcessor, err: errBudget, cause: errBudget, start: start}).attempts
			require.Len(t, stillOut, 1)
			require.Equal(t, wantOutcome, stillOut[0].outcome, "relay_end, with the attempt still out")

			time.Sleep(outFor)
			cut() // the request's end, as ProcessRelaySend's deferred cancel
			waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Second)
			defer cancelWait()
			relayProcessor.WaitForResults(waitCtx)

			_, _, protocolErrors := relayProcessor.GetResultsData()
			require.Len(t, protocolErrors, 1, "setup: the cut attempt came back as a protocol error")
			cameBack := rpcss.buildRelayEnd(ctx, relayEndInput{protocolMessage: protocolMsg, processor: relayProcessor, err: errBudget, cause: errBudget, start: start}).attempts
			require.Len(t, cameBack, 1)
			require.Equal(t, wantOutcome, cameBack[0].outcome, "relay_end, once the attempt came back")

			const wantCounts = uint64(1)
			require.Equal(t, wantCounts, endpoint.ConnectionRefusalCount(), "endpoint health")
			require.NotEmpty(t, session.ConsecutiveErrors, "the session's release")
			errored := endpointOutcomeCount(t, "rpc_endpoint_total_errored", provider) - erroredBefore
			cancelled := endpointOutcomeCount(t, "rpc_endpoint_total_cancelled", provider) - cancelledBefore
			require.Equal(t, []float64{1, 0}, []float64{errored, cancelled}, "the per-endpoint metric: an error")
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
