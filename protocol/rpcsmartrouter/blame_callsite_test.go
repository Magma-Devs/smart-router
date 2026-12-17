package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/qos"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// The blame verdict at its call site, which is where both earlier versions of it were wrong.
//
// The session-manager methods are covered in isolation, but that was never the risky part — the
// risk is which of them the dispatcher picks. Getting it wrong in one direction forgives an endpoint
// that hung; in the other it reintroduces MAG-2648, blaming every healthy endpoint that merely lost
// a race. Both versions passed every test that existed at the time.
//
// The dispatch can carry the request's budget, as the relay loop sets it (withRequestBudget). The
// dispatcher reads it where the copy would leave: a copy that would leave once the budget has ended is
// not sent, so its endpoint is never asked and nothing counts against it (MAG-6428). That holds too
// for a copy whose instruction the relay loop took while the budget remained, and which reaches that
// point only after the end: session selection runs after the loop's check. The session release, the
// endpoint's unhealthy mark and the protocol-error count all read the attempt the same way.
func TestBlameAtCallSite(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stopReason string
		// budgetEnds, when set, is the end of the budget the dispatch carries, read just before the
		// attempt is sent. Nil carries none.
		budgetEnds func() time.Time
		// takenInTime sends the attempt through the relay loop (runRelayTasks), on an instruction it
		// takes while the budget remains, with a dispatch that reaches the point where the copy would
		// leave only after the end, as a slow session selection does.
		takenInTime bool
		// wantSent is whether the copy goes out at all.
		wantSent   bool
		wantBlamed bool
		why        string
	}{
		{
			name:       "budget expired with the endpoint still silent",
			stopReason: relaycore.StopReasonProcessingTimeout,
			wantSent:   true,
			wantBlamed: true,
			why:        "it was given every second the request had and produced nothing — a hang",
		},
		{
			name:       "budget expired, the attempt sent while the budget remained",
			stopReason: relaycore.StopReasonProcessingTimeout,
			budgetEnds: func() time.Time { return time.Now().Add(time.Hour) },
			wantSent:   true,
			wantBlamed: true,
			why:        "sent within the budget and still silent when it ran out: a hang, as when the dispatch carries no end",
		},
		{
			name:       "budget expired, the copy reaching the point where it would leave after the end",
			stopReason: relaycore.StopReasonProcessingTimeout,
			budgetEnds: func() time.Time { return time.Now().Add(-time.Millisecond) },
			wantBlamed: false,
			why:        "MAG-6428: no copy leaves once the budget has ended, so the endpoint was never asked and nothing counts against it",
		},
		{
			name:        "budget expired, the instruction taken in time, the copy reaching the point where it would leave after the end",
			stopReason:  relaycore.StopReasonProcessingTimeout,
			takenInTime: true,
			wantBlamed:  false,
			why:         "MAG-6428: the relay loop took it while the budget remained, but its copy would have left after the end, so it is not sent and nothing counts against the endpoint",
		},
		{
			name:       "another endpoint answered first",
			stopReason: "Success",
			wantSent:   true,
			wantBlamed: false,
			why:        "MAG-2648: a race loser still inside its budget was cut short, not shown to be unavailable",
		},
		{
			name:       "the policy stopped the request",
			stopReason: "AllProvidersExhausted",
			wantSent:   true,
			wantBlamed: false,
			why:        "the request ended on a decision, so nothing was proved about this endpoint",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			// Never answers, so the only thing that can end its relay is our cancellation.
			release := make(chan struct{})
			var arrivals atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrivals.Add(1)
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

			chainMsg, err := chainParser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/latest", nil,
				http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			require.NoError(t, err)
			relayData := relayprotocol.NewRelayData(ctx, http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/latest",
				nil, 0, spectypes.LATEST_BLOCK, "rest", chainMsg.GetRPCMessage().GetHeaders(),
				chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
			protocolMsg := chainlib.NewProtocolMessage(chainMsg, nil, relayData, "test", "1.2.3.4")

			endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL}
			directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
			require.NoError(t, err)
			session := &routersession.SingleConsumerSession{
				Parent: &routersession.ConsumerSessionsWithProvider{
					PublicAddress: "provider@silent",
					Endpoints:     []*routersession.Endpoint{endpoint},
				},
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
			sessions := routersession.ConsumerSessionsMap{"provider@silent": &routersession.SessionInfo{Session: session}}
			usedProviders.AddUsed(sessions, nil)
			require.NoError(t, session.SetUsageForSession(0, nil, usedProviders, routersession.NewRouterKey(nil)))

			sm := &budgetCallSiteStateMachine{usedProviders: usedProviders, protocolMessage: protocolMsg}
			relayProcessor := relaycore.NewRelayProcessor(ctx, nil, hubRESTMetrics, hubRESTMetrics,
				sm)
			// The dispatcher reads this to decide, exactly as ProcessRelaySend sets it before the
			// deferred cancel that releases the goroutines.
			relayProcessor.SetStopReason(tc.stopReason)

			rpcEndpoint := &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: "rest"}
			rpcss := &RPCSmartRouterServer{
				listenEndpoint:    rpcEndpoint,
				chainParser:       chainParser,
				consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
				sessionManager: routersession.NewConsumerSessionManager(rpcEndpoint,
					provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
					nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage()),
				relayErrors: relaycore.NewRelayErrorTally(),
			}

			var sendErr error
			send := func(dispatchCtx context.Context) context.CancelFunc {
				relayCtx, cancelRelay := context.WithCancel(dispatchCtx)
				sendErr = rpcss.sendRelayToDirectEndpoints(relayCtx, sessions, protocolMsg, relayProcessor, nil, nil, common.CacheLookupReport{})
				return cancelRelay
			}
			var cancelRelay context.CancelFunc
			switch {
			case tc.takenInTime:
				ends := time.Now().Add(50 * time.Millisecond)
				tasks := make(chan relaycore.RelayStateSendInstructions, 2)
				tasks <- relaycore.RelayStateSendInstructions{NumOfProviders: 1, BudgetEnds: ends}
				tasks <- relaycore.RelayStateSendInstructions{Done: true, StopReason: tc.stopReason}
				close(tasks)
				sink := &recordingTaskSink{}
				_, done := runRelayTasks(ctx, tasks, sink, func(taskCtx context.Context, _ relaycore.RelayStateSendInstructions) error {
					time.Sleep(time.Until(ends) + 10*time.Millisecond) // session selection runs past the end
					cancelRelay = send(taskCtx)
					return sendErr
				})
				require.True(t, done)
				require.NotNil(t, cancelRelay, "setup: the relay loop took the instruction in time")
				require.Equal(t, []error{relaycore.ErrNoWindowLeft}, sink.updates, "the state machine hears that no copy was sent")
			case tc.budgetEnds != nil:
				cancelRelay = send(withRequestBudget(ctx, requestBudget{ends: tc.budgetEnds()}))
			default:
				cancelRelay = send(ctx)
			}

			if tc.wantSent {
				require.NoError(t, sendErr)
				// Cancel the way the request does when it unwinds, then let the goroutine release.
				time.Sleep(200 * time.Millisecond)
				cancelRelay()
				waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Second)
				defer cancelWait()
				relayProcessor.WaitForResults(waitCtx)
				time.Sleep(200 * time.Millisecond)
				require.EqualValues(t, 1, arrivals.Load(), "setup: the copy reached the upstream")
			} else {
				cancelRelay()
				require.ErrorIs(t, sendErr, relaycore.ErrNoWindowLeft, "the dispatcher reports that no copy was sent")
				time.Sleep(200 * time.Millisecond)
				require.Zero(t, arrivals.Load(), "no copy reached the upstream")
				require.Zero(t, usedProviders.CurrentlyUsed(), "its session went back unused")
				require.Empty(t, usedProviders.Dispatches(), "no attempt is listed")
				_, ok := session.TryUseSession()
				require.True(t, ok, "the session is free again")
			}

			// ConsecutiveErrors is what the blamed path appends and the forgiven path does not.
			blamed := len(session.ConsecutiveErrors) > 0
			require.Equal(t, tc.wantBlamed, blamed, tc.why)
			// Whether the endpoint is marked unhealthy, and the protocol-error count, read the attempt as
			// the session release does.
			require.Equal(t, tc.wantBlamed, endpoint.ConnectionRefusalCount() > 0, "endpoint marked unhealthy: %s", tc.why)
			require.Equal(t, tc.wantBlamed, len(rpcss.relayErrors.Counts()) > 0, "protocol-error count: %s", tc.why)
		})
	}
}
