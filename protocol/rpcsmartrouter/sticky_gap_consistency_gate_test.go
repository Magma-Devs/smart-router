package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// gateBlockedProviders is a router-providers-block list.
type gateBlockedProviders []string

func (b gateBlockedProviders) GetBlockedProviders() []string { return b }

// MAG-5857: the consistency gate holds a sticky request to the session's node for its method, the gap
// pin's node included (MAG-4123). The session's own pin is a provider whose only url lists the balances
// api, and its gap pin is made on a node 150 blocks behind the chain tip while a fresh node that could
// take the method is in the pairing. A request for the blocks api, which the session's provider has no
// url for, is refused naming the lag, and the fresh node is never handed it.
func TestConsistencyGate_RefusesAStickyRequestWhoseGapNodeLags(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlib.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	const balancesAPI, blocksAPI = "/cosmos/bank/v1beta1/balances/{address}", "/cosmos/base/tendermint/v1beta1/blocks/latest"
	chainTip := seedChainTip(200)
	endpointtip.Default().Reset()
	t.Cleanup(endpointtip.Default().Reset)
	urls := map[string]string{"first": "http://first:1317", "lagging": "http://lagging:1317", "fresh": "http://fresh:1317"}
	tips := map[string]int64{"first": 200, "lagging": 50, "fresh": 200}
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	pairing := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i, name := range []string{"first", "lagging", "fresh"} {
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: urls[name]}, 5, spectypes.APIInterfaceRest)
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: urls[name], Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		if name == "first" {
			endpoint.Methods = map[string]struct{}{balancesAPI: {}}
		}
		provider := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		pairing[uint64(i)] = provider
		seedEndpointTip("COSMOSHUB", spectypes.APIInterfaceRest, urls[name], tips[name])
	}
	require.NoError(t, csm.UpdateAllProviders(1, pairing, nil))

	getSessions := func(method string, used *routersession.UsedProviders) routersession.ConsumerSessionsMap {
		t.Helper()
		sessions, err := csm.GetSessions(ctx, 1, 10, used, spectypes.LATEST_BLOCK, "", nil, common.NO_STATE, 0, "session", "",
			routersession.GetSessionsOptions{Method: method})
		require.NoError(t, err, method)
		return sessions
	}
	// The session's pin, on the provider that lists the balances api, and its gap pin, on the lagging
	// node: each made while the providers that should not get it are blocked for that request.
	require.Contains(t, getSessions(balancesAPI, routersession.NewUsedProviders(gateBlockedProviders{"lagging", "fresh"})), "first")
	require.Contains(t, getSessions(blocksAPI, routersession.NewUsedProviders(gateBlockedProviders{"fresh"})), "lagging")

	usedProviders := routersession.NewUsedProviders(nil)
	sessions := getSessions(blocksAPI, usedProviders)
	require.Len(t, sessions, 1)
	require.Contains(t, sessions, "lagging", "the session's gap pin takes the request")

	msg := &MockProtocolMessage{
		api:              &spectypes.Api{Name: blocksAPI},
		requestedBlock:   spectypes.LATEST_BLOCK,
		userData:         common.UserData{DappId: "test", ConsumerIp: "1.2.3.4"},
		directiveHeaders: map[string]string{common.STICKINESS_HEADER_NAME: "session"},
	}
	relayProcessor := relaycore.NewRelayProcessor(ctx, nil, cvGuardMetrics{}, cvGuardMetrics{}, &budgetCallSiteStateMachine{usedProviders: usedProviders, protocolMessage: msg})
	rpcss := &RPCSmartRouterServer{
		listenEndpoint:    rpcEndpoint,
		chainParser:       chainParser,
		consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
		chainState:        chainTip,
		sessionManager:    csm,
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = rpcss.sendRelayToDirectEndpoints(callCtx, sessions, msg, relayProcessor, nil, nil, common.CacheLookupReport{})
	require.True(t, relaycore.PinnedUpstreamUnservable(err), "the request ends on the gap node's lag, with no retry on the fresh node: %v", err)
	require.Contains(t, err.Error(), "too far behind the chain tip")
}
