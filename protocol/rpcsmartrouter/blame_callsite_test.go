package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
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
// The dispatch can carry the request's clock, as the relay loop sets it (withRequestClock): when the
// budget ends and when the attempt's window starts. A budget cut counts against the attempt only when
// its whole window lay within the budget, so one sent after the end keeps the exemption (MAG-6470).
// The session release, endpoint health and the protocol-error count all read the attempt the same
// way.
func TestBlameAtCallSite(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stopReason string
		// budgetEnds, when set, is the end of the budget the dispatch carries, read just before the
		// attempt is sent, whose window starts then. Nil carries no clock.
		budgetEnds func() time.Time
		// askedEarly starts the attempt's window an hour before the budget's end instead: the state
		// machine asked for it a whole window before then, and its dispatch took that long.
		askedEarly bool
		wantBlamed bool
		why        string
	}{
		{
			name:       "budget expired with the endpoint still silent",
			stopReason: relaycore.StopReasonProcessingTimeout,
			wantBlamed: true,
			why:        "it was given every second the request had and produced nothing — a hang",
		},
		{
			name:       "budget expired, the attempt sent while the budget remained",
			stopReason: relaycore.StopReasonProcessingTimeout,
			budgetEnds: func() time.Time { return time.Now().Add(time.Hour) },
			wantBlamed: true,
			why:        "sent within the budget and still silent when it ran out: a hang, as when the dispatch carries no end",
		},
		{
			name:       "budget expired, the attempt sent after it had ended",
			stopReason: relaycore.StopReasonProcessingTimeout,
			budgetEnds: func() time.Time { return time.Now().Add(-time.Millisecond) },
			wantBlamed: false,
			why:        "MAG-6470: an attempt sent once the budget had ended was never out within it, so its window runs past the budget and the cut proves nothing about the endpoint",
		},
		{
			name:       "budget expired, the attempt sent after it had ended, asked for a whole window before",
			stopReason: relaycore.StopReasonProcessingTimeout,
			budgetEnds: func() time.Time { return time.Now().Add(-time.Millisecond) },
			askedEarly: true,
			wantBlamed: false,
			why:        "MAG-6428: its window lay inside the budget, but it went out after the budget had ended, so it was never out within it",
		},
		{
			name:       "another endpoint answered first",
			stopReason: "Success",
			wantBlamed: false,
			why:        "MAG-2648: a race loser still inside its budget was cut short, not shown to be unavailable",
		},
		{
			name:       "the policy stopped the request",
			stopReason: "AllProvidersExhausted",
			wantBlamed: false,
			why:        "the request ended on a decision, so nothing was proved about this endpoint",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			// Never answers, so the only thing that can end its relay is our cancellation.
			release := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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

			dispatchCtx := ctx
			if tc.budgetEnds != nil {
				ends, starts := tc.budgetEnds(), time.Now()
				if tc.askedEarly {
					starts = ends.Add(-time.Hour)
				}
				dispatchCtx = withRequestClock(ctx, relaycore.RelayStateSendInstructions{BudgetEnds: ends, WindowStarts: starts})
			}
			relayCtx, cancelRelay := context.WithCancel(dispatchCtx)
			require.NoError(t, rpcss.sendRelayToDirectEndpoints(relayCtx, sessions, protocolMsg, relayProcessor, nil, nil, common.CacheLookupReport{}))

			// Cancel the way the request does when it unwinds, then let the goroutine release.
			time.Sleep(200 * time.Millisecond)
			cancelRelay()
			waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Second)
			defer cancelWait()
			relayProcessor.WaitForResults(waitCtx)
			time.Sleep(200 * time.Millisecond)

			// ConsecutiveErrors is what the blamed path appends and the forgiven path does not.
			blamed := len(session.ConsecutiveErrors) > 0
			require.Equal(t, tc.wantBlamed, blamed, tc.why)
			// Endpoint health and the protocol-error count read the attempt as the session release does.
			require.Equal(t, tc.wantBlamed, endpoint.ConnectionRefusalCount() > 0, "endpoint health: %s", tc.why)
			require.Equal(t, tc.wantBlamed, len(rpcss.relayErrors.Counts()) > 0, "protocol-error count: %s", tc.why)
		})
	}
}
