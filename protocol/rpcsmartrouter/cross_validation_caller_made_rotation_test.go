package rpcsmartrouter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// MAG-6223: a provider out of rotation is the fleet's state, never the caller's. A refusal of a request
// the caller's headers shaped is the caller's to fix only when the providers the router holds could not
// staff those headers even with every one of them back in rotation. While one is out, the request keeps
// the fleet's refusal (503 NO_PROVIDERS), so the client tries again later, and crossValidationFailFast
// counts it in the cross-validation metrics, where the insufficient-capacity alert reads it.
//
// carol's only endpoint is switched off. The first request asks for all three providers: the guard
// passes it, and selection takes carol out of rotation when it reaches her. The second request is the
// case under test.
func TestCrossValidationAProviderOutOfRotationIsNeverTheCallersRefusal(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	one, two := 1, 2
	numbers := func(maxParticipants, agreementThreshold string) map[string]string {
		return map[string]string{
			common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    maxParticipants,
			common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: agreementThreshold,
		}
	}
	for _, tc := range []struct {
		name    string
		labels  map[string]string // each provider's group label
		policy  *CrossValidationPolicy
		headers map[string]string
		reason  string
		callers bool
	}{
		{
			name:    "case 1: the caller's max-participants, no policy, fits the providers the router holds",
			headers: numbers("3", "2"),
			reason:  common.CrossValidationReasonInsufficientCapacity,
		},
		{
			name:    "case 1: the caller's max-participants above a policy the providers in rotation can staff, fits the providers the router holds",
			policy:  &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &two}, AgreementThreshold: Bound{Floor: &two}},
			headers: numbers("3", "2"),
			reason:  common.CrossValidationReasonInsufficientCapacity,
		},
		{
			name:    "case 1: the caller's groups, whose provider out of rotation is what they lack",
			labels:  map[string]string{"alice": "a", "bob": "b", "carol": "b"},
			policy:  &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &two}, AgreementThreshold: Bound{Floor: &one}},
			headers: map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: "b"},
			reason:  common.CrossValidationReasonInsufficientCapacity,
		},
		{
			// The control: four is more than the router holds, so no recovery serves these headers.
			name:    "case 1: the caller's max-participants above every provider the router holds",
			headers: numbers("4", "2"),
			reason:  common.CrossValidationReasonInsufficientCapacity, callers: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			hits, server := newOutOfRotationServer(t, chainParser, logs, tc.labels, "carol")
			if tc.policy != nil {
				resolver, resolverErr := NewCrossValidationPolicyResolver(CrossValidationConfig{Policies: []CrossValidationPolicyEntry{{
					ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, Method: "eth_getBalance", CrossValidationPolicy: *tc.policy,
				}}})
				require.NoError(t, resolverErr)
				server.crossValidationResolver = resolver
			}

			_, _ = sendOutOfRotationRead(t, ctx, chainParser, server, numbers("3", "2"))
			require.Equal(t, 2, server.sessionManager.GetNumberOfValidProviders(), "premise: carol is out of rotation")
			sent := hits["alice"].Load() + hits["bob"].Load() + hits["carol"].Load()

			result, err := sendOutOfRotationRead(t, ctx, chainParser, server, tc.headers)
			require.Error(t, err)
			require.NotNil(t, result)
			require.Equal(t, tc.reason, result.CrossValidationFailureReason)
			require.Equal(t, tc.callers, errors.Is(err, chainlib.ErrCrossValidationHeadersAskTooMuch), "the caller's to fix: %v", err)
			require.ErrorIs(t, err, routersession.PairingListEmptyError, "a no-provider refusal either way")
			require.Equal(t, sent, hits["alice"].Load()+hits["bob"].Load()+hits["carol"].Load(), "the guard refuses before any relay")
		})
	}
}

// newOutOfRotationServer builds a router whose session manager pairs alice, bob and carol, each a local
// upstream that answers every request and counts it, with the group labels given (none by default). The
// providers named in switchedOff start with their only endpoint out of rotation, so selection blocks
// each one when it reaches it. No cross-validation policy is set.
func newOutOfRotationServer(t *testing.T, chainParser chainlib.ChainParser, logs *metrics.RPCConsumerLogs, labels map[string]string, switchedOff ...string) (map[string]*atomic.Int64, *RPCSmartRouterServer) {
	t.Helper()
	ctx := context.Background()
	out := make(map[string]bool, len(switchedOff))
	for _, name := range switchedOff {
		out[name] = true
	}
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())

	names := []string{"alice", "bob", "carol"}
	hits := make(map[string]*atomic.Int64, len(names))
	providers := make(map[uint64]*routersession.ConsumerSessionsWithProvider, len(names))
	for i, name := range names {
		counter := &atomic.Int64{}
		hits[name] = counter
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			counter.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x10"}`))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: !out[name], DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		provider.GroupLabel = labels[name]
		providers[uint64(i)] = provider
	}
	require.NoError(t, csm.UpdateAllProviders(1, providers, nil))
	return hits, &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}
}

// sendOutOfRotationRead sends an eth_getBalance with headers through server's relay path.
func sendOutOfRotationRead(t *testing.T, ctx context.Context, chainParser chainlib.ChainParser, server *RPCSmartRouterServer, headers map[string]string) (*common.RelayResult, error) {
	t.Helper()
	body := []byte(`{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"],"id":1}`)
	chainMessage, err := chainParser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(ctx, http.MethodPost, "", body, 0, spectypes.LATEST_BLOCK, spectypes.APIInterfaceJsonRPC,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return server.SendParsedRelay(callCtx, nil, chainlib.NewProtocolMessage(chainMessage, headers, relayData, "dapp", "1.2.3.4"))
}

// A configured primary that has not passed its verification yet is the fleet's state too: the session
// manager does not hold it, so the guard counts it as able to take the request when it tells the caller's
// refusal from the fleet's. Here the server holds three primaries in a and one in b, and the operator
// configured a second primary in b, down since startup.
func TestValidateCrossValidationCapacity_AConfiguredPrimaryNotYetVerifiedIsNeverTheCallersRefusal(t *testing.T) {
	ctx := context.Background()
	headers := func(params, without *common.CrossValidationParams) *common.CrossValidationParams {
		params.FromCallerHeaders = true
		params.WithoutCallerHeaders = without
		return params
	}
	for _, tc := range []struct {
		name    string
		params  *common.CrossValidationParams
		reason  string
		callers bool
	}{
		{
			name:   "case 1: the caller's max-participants fits the configured primaries",
			params: headers(&common.CrossValidationParams{MaxParticipants: 5, AgreementThreshold: 1, MinGroups: 1}, nil),
			reason: common.CrossValidationReasonInsufficientCapacity,
		},
		{
			name:   "case 1: the caller's max-participants above the configured primaries",
			params: headers(&common.CrossValidationParams{MaxParticipants: 6, AgreementThreshold: 1, MinGroups: 1}, nil),
			reason: common.CrossValidationReasonInsufficientCapacity, callers: true,
		},
		{
			name: "case 1: the caller's group lacks only the primary not yet verified",
			params: headers(&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 1, Groups: []string{"b"}},
				&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 1}),
			reason: common.CrossValidationReasonInsufficientCapacity,
		},
		{
			name: "case 3: the caller's agreement-threshold is more than b has verified providers for",
			params: headers(&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true},
				&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 1, MinGroups: 2, PerGroupQuorum: true}),
			reason: common.CrossValidationReasonInsufficientGroups,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := capacityCallerMadeServer(t, "a", "a", "a", "b")
			srv.configuredPrimaryGroups = map[string]int{"a": 3, "b": 2}
			reason, err := srv.validateCrossValidationCapacity(ctx, relaycore.CrossValidation, tc.params, "", nil, "")
			require.Error(t, err)
			require.Equal(t, tc.reason, reason)
			require.Equal(t, tc.callers, errors.Is(err, chainlib.ErrCrossValidationHeadersAskTooMuch), "the caller's to fix: %v", err)
			require.ErrorIs(t, err, routersession.PairingListEmptyError)
		})
	}
}
