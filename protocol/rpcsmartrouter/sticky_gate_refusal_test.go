package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// A quiet sticky session whose node has died reads latest. The consistency gate refuses each read before
// it is sent, so none of them fails on the node. The refusals are what tells the claim that the node is
// down (MAG-6881). A node that lags and still answers keeps the session, however many reads the gate
// refuses.
func TestConsistencyGate_ItsRefusalsLetAStickySessionLeaveASilentNode(t *testing.T) {
	ctx := context.Background()
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		alive  bool
		leaves bool
	}{
		"silent":               {alive: false, leaves: true},
		"lags, and it answers": {alive: true, leaves: false},
	} {
		t.Run(name, func(t *testing.T) {
			csm := stickyClaimsTestCSM(t, "COSMOSHUB", &stickyClaimsTestRegistry{claims: map[string]string{}, active: true})
			endpoint := csm.GetAllDirectRPCEndpoints()[0].Endpoint
			endpointtip.Default().Reset()
			seedEndpointTip("COSMOSHUB", "rest", endpoint.NetworkAddress, 50)
			endpoint.RecordPollOutcome(true, tc.alive)
			rpcss := &RPCSmartRouterServer{
				listenEndpoint:    &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: "rest"},
				chainParser:       chainParser,
				consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
				chainState:        seedChainTip(200),
				sessionManager:    csm,
			}
			msg := &MockProtocolMessage{
				api:              &spectypes.Api{Name: "/cosmos/base/tendermint/v1beta1/blocks/latest"},
				requestedBlock:   spectypes.LATEST_BLOCK,
				userData:         common.UserData{DappId: "test", ClientIp: "1.2.3.4"},
				directiveHeaders: map[string]string{common.STICKINESS_HEADER_NAME: "s1"},
			}
			// read sends one request of the session through selection and the gate, and reports whether
			// selection found the session's node down.
			read := func() (leftTheClaim bool) {
				_, before := csm.StickyClaimCounts()
				usedProviders := routersession.NewUsedProviders(nil)
				sessions, err := csm.GetSessions(ctx, 1, 10, usedProviders, spectypes.LATEST_BLOCK, "", nil, common.NO_STATE, 0, "s1", "")
				require.NoError(t, err)
				relayProcessor := relaycore.NewRelayProcessor(ctx, nil, hubRESTMetrics, hubRESTMetrics, &budgetCallSiteStateMachine{usedProviders: usedProviders, protocolMessage: msg})
				callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				err = rpcss.sendRelayToDirectEndpoints(callCtx, sessions, msg, relayProcessor, nil, nil, common.CacheLookupReport{})
				require.ErrorIs(t, err, routersession.SelectedProviderUnavailableError, "the gate refuses the read")
				_, after := csm.StickyClaimCounts()
				return after["no_candidate"] > before["no_candidate"]
			}

			for i := 0; i < 3; i++ {
				require.False(t, read(), "after %d refusals", i)
			}
			require.Equal(t, tc.leaves, read())
		})
	}
}
