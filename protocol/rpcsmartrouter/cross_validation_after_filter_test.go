package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/qos"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// crossValidationCallSiteStateMachine is budgetCallSiteStateMachine for a cross-validated request.
type crossValidationCallSiteStateMachine struct {
	budgetCallSiteStateMachine
	params *common.CrossValidationParams
}

func (m *crossValidationCallSiteStateMachine) GetSelection() relaycore.Selection {
	return relaycore.CrossValidation
}

func (m *crossValidationCallSiteStateMachine) GetCrossValidationParams() *common.CrossValidationParams {
	return m.params
}

// A cross-validated request whose sessions the consistency check leaves short of its agreement
// threshold is refused before any relay is sent, as insufficient-capacity. The refusal's own words
// are its sentence for a gRPC caller, not the no-provider sentence it wraps.
func TestSendRelayToDirectEndpoints_ACrossValidationTheConsistencyCheckLeavesShortHasItsSentence(t *testing.T) {
	ctx := context.Background()
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	// One endpoint at the chain tip and one far behind it: the check keeps one session of the two
	// the agreement threshold needs.
	chainTip := seedChainTip(200)
	endpointtip.Default().Reset()
	t.Cleanup(endpointtip.Default().Reset)
	current := &routersession.Endpoint{NetworkAddress: "http://current:8545"}
	seedEndpointTip("COSMOSHUB", "rest", "http://current:8545", 200)
	behind := &routersession.Endpoint{NetworkAddress: "http://behind:8545"}
	seedEndpointTip("COSMOSHUB", "rest", "http://behind:8545", 50)

	usedProviders := routersession.NewUsedProviders(nil)
	plainKey := routersession.NewRouterKey(nil)
	sessions := routersession.ConsumerSessionsMap{}
	for address, endpoint := range map[string]*routersession.Endpoint{"provider@current": current, "provider@behind": behind} {
		session := &routersession.SingleConsumerSession{
			Parent:     &routersession.ConsumerSessionsWithProvider{PublicAddress: address, Endpoints: []*routersession.Endpoint{endpoint}},
			Connection: &routersession.DirectRPCSessionConnection{Endpoint: endpoint},
			QoSManager: qos.NewQoSManager(),
		}
		_, ok := session.TryUseSession()
		require.True(t, ok, "test setup: failed to lock session")
		require.NoError(t, session.SetUsageForSession(0, nil, usedProviders, plainKey))
		sessions[address] = &routersession.SessionInfo{Session: session}
	}
	usedProviders.AddUsed(sessions, nil)

	msg := &MockProtocolMessage{
		api:            &spectypes.Api{Name: "/cosmos/base/tendermint/v1beta1/blocks/latest"},
		requestedBlock: spectypes.LATEST_BLOCK,
		userData:       common.UserData{DappId: "test", ConsumerIp: "1.2.3.4"},
	}
	params := &common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 2, MinGroups: 1}
	stateMachine := &crossValidationCallSiteStateMachine{budgetCallSiteStateMachine{usedProviders: usedProviders, protocolMessage: msg}, params}
	relayProcessor := relaycore.NewRelayProcessor(ctx, params, hubRESTMetrics, hubRESTMetrics, stateMachine)
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: "rest"}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
	rpcss := &RPCSmartRouterServer{
		listenEndpoint:    rpcEndpoint,
		chainParser:       chainParser,
		consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
		chainState:        chainTip,
		sessionManager: routersession.NewConsumerSessionManager(
			rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage()),
	}

	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = rpcss.sendRelayToDirectEndpoints(callCtx, sessions, msg, relayProcessor, nil, nil, common.CacheLookupReport{})

	require.ErrorIs(t, err, routersession.PairingListEmptyError)
	require.Equal(t, common.CrossValidationReasonInsufficientCapacity, relayProcessor.GetCrossValidationFailFastReason())
	requireRouterSentence(t, err, "insufficient sessions for cross-validation consensus after consistency filter")
}
