package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// These tests cover the router-cross-validation-groups request header (MAG-6214): a caller names
// the provider groups a cross-validated request may ask.

// TestCrossValidationGroups_StateMachine covers where the header is read, where it is ignored and
// where it is refused.
func TestCrossValidationGroups_StateMachine(t *testing.T) {
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	const specID, apiInterface = "ETH1", "jsonrpc"
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, specID, spectypes.APIInterfaceJsonRPC, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	const read = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x10", false],"id":1}`
	const write = `{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x00"],"id":1}`
	message := func(body string, headers map[string]string) chainlib.ProtocolMessage {
		chainMessage, parseErr := chainParser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, parseErr)
		return chainlib.NewProtocolMessage(chainMessage, headers, nil, "dapp", "1.2.3.4")
	}
	machine := func(body string, headers map[string]string, resolver *CrossValidationPolicyResolver) (RelayStateMachine, error) {
		return NewSmartRouterRelayStateMachineWithPolicy(ctx, routersession.NewUsedProviders(nil), &SmartRouterRelaySenderMock{retValue: nil}, message(body, headers), nil, false, resolver, specID, apiInterface)
	}
	policy := func(p CrossValidationPolicy) *CrossValidationPolicyResolver {
		resolver, resolverErr := NewCrossValidationPolicyResolver(CrossValidationConfig{
			Policies: []CrossValidationPolicyEntry{{ChainID: specID, ApiInterface: apiInterface, Method: "eth_getBlockByNumber", CrossValidationPolicy: p}},
		})
		require.NoError(t, resolverErr)
		return resolver
	}
	numbers := func(groups string) map[string]string {
		return map[string]string{
			common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "2",
			common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
			common.CROSS_VALIDATION_HEADER_GROUPS:              groups,
		}
	}

	t.Run("with the two numbers, the request is cross-validated among the named groups", func(t *testing.T) {
		sm, smErr := machine(read, numbers(" external , vendors,external"), nil)
		require.NoError(t, smErr)
		require.Equal(t, relaycore.CrossValidation, sm.GetSelection())
		require.Equal(t, []string{"external", "vendors"}, sm.GetCrossValidationParams().Groups, "trimmed, without repeats, in the order given")
		require.Equal(t, 2, sm.GetCrossValidationParams().MaxParticipants)
	})

	t.Run("without the header nothing changes", func(t *testing.T) {
		headers := numbers("external")
		delete(headers, common.CROSS_VALIDATION_HEADER_GROUPS)
		sm, smErr := machine(read, headers, nil)
		require.NoError(t, smErr)
		require.Equal(t, relaycore.CrossValidation, sm.GetSelection())
		require.Empty(t, sm.GetCrossValidationParams().Groups)
	})

	t.Run("on a request that is not cross-validated it is refused", func(t *testing.T) {
		_, smErr := machine(read, map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: "external"}, nil)
		require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationHeaders)
		requireRouterSentence(t, smErr, "cross-validation groups header requires a cross-validated request: send max-participants and agreement-threshold with it")
	})

	t.Run("a header that names no group is refused", func(t *testing.T) {
		for _, empty := range []string{"", " ", ",", " , "} {
			_, smErr := machine(read, numbers(empty), nil)
			require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationHeaders, "value %q", empty)
			requireRouterSentence(t, smErr, "invalid cross-validation groups: name at least one provider group")
		}
	})

	t.Run("on a write it is ignored with the other cross-validation headers", func(t *testing.T) {
		for _, headers := range []map[string]string{numbers("external"), {common.CROSS_VALIDATION_HEADER_GROUPS: "external"}, numbers("")} {
			sm, smErr := machine(write, headers, nil)
			require.NoError(t, smErr)
			require.Equal(t, relaycore.Stateful, sm.GetSelection())
			require.Nil(t, sm.GetCrossValidationParams())
		}
	})

	t.Run("where the operator forbids caller cross-validation it is ignored", func(t *testing.T) {
		forbid := policy(CrossValidationPolicy{ForbidCallerCV: true})
		for _, headers := range []map[string]string{numbers("external"), {common.CROSS_VALIDATION_HEADER_GROUPS: "external"}, numbers("")} {
			sm, smErr := machine(read, headers, forbid)
			require.NoError(t, smErr)
			require.Equal(t, relaycore.Stateless, sm.GetSelection())
			require.Nil(t, sm.GetCrossValidationParams())
		}
	})

	t.Run("it narrows an operator's policy too, with or without the caller's numbers", func(t *testing.T) {
		enabled := policy(CrossValidationPolicy{Enabled: true})
		for _, headers := range []map[string]string{numbers("external"), {common.CROSS_VALIDATION_HEADER_GROUPS: "external"}} {
			sm, smErr := machine(read, headers, enabled)
			require.NoError(t, smErr)
			require.Equal(t, relaycore.CrossValidation, sm.GetSelection())
			require.Equal(t, []string{"external"}, sm.GetCrossValidationParams().Groups)
		}
		// And the policy without the header is as it was.
		sm, smErr := machine(read, nil, enabled)
		require.NoError(t, smErr)
		require.Empty(t, sm.GetCrossValidationParams().Groups)
	})

	t.Run("under an operator's policy a header that names no group is refused", func(t *testing.T) {
		_, smErr := machine(read, map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: ","}, policy(CrossValidationPolicy{Enabled: true}))
		require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationHeaders)
	})
}

// TestCrossValidationGroups_TheCapacityGuardCountsTheNamedGroupsAlone: a request that names its
// groups can ask the providers of those groups only, so they are all the guard counts.
func TestCrossValidationGroups_TheCapacityGuardCountsTheNamedGroupsAlone(t *testing.T) {
	// Two of the customer's own nodes, two outside sources, and one provider with no label.
	srv := newCapacityTestServer(t, map[string]string{
		"own-1": "internal", "own-2": "internal", "out-1": "external", "out-2": "external", "plain": "",
	})
	ctx := context.Background()
	check := func(params common.CrossValidationParams) (string, error) {
		return srv.validateCrossValidationCapacity(ctx, relaycore.CrossValidation, &params, "", nil, "")
	}

	t.Run("two of two in the named group", func(t *testing.T) {
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 2, MinGroups: 1, Groups: []string{"external"}})
		require.NoError(t, err)
		require.Empty(t, reason)
	})

	t.Run("more than the named group holds is refused, although the router has five providers", func(t *testing.T) {
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 3, MinGroups: 1, Groups: []string{"external"}})
		require.Error(t, err)
		require.Equal(t, common.CrossValidationReasonInsufficientCapacity, reason)
		requireRouterSentence(t, err, "requested cross-validation maxParticipants exceeds available candidate endpoints")

		// The same request without the header is served: nothing changed for it.
		reason, err = check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 3, MinGroups: 1})
		require.NoError(t, err)
		require.Empty(t, reason)
	})

	t.Run("a group no provider carries is refused", func(t *testing.T) {
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 1, MaxParticipants: 1, MinGroups: 1, Groups: []string{"nobody"}})
		require.Error(t, err)
		require.Equal(t, common.CrossValidationReasonInsufficientCapacity, reason)
	})

	t.Run("two named groups are counted together", func(t *testing.T) {
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 4, MinGroups: 2, Groups: []string{"external", "internal"}})
		require.NoError(t, err)
		require.Empty(t, reason)
	})

	t.Run("the providers with no label are the group named default", func(t *testing.T) {
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 1, MaxParticipants: 1, MinGroups: 1, Groups: []string{common.DefaultProviderGroup}})
		require.NoError(t, err)
		require.Empty(t, reason)
	})

	t.Run("a policy that needs two groups cannot be met inside one named group", func(t *testing.T) {
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 2, MinGroups: 2, Groups: []string{"external"}})
		require.Error(t, err)
		require.Equal(t, common.CrossValidationReasonInsufficientGroups, reason)
	})

	t.Run("per-group quorum counts the named groups alone", func(t *testing.T) {
		// Two named groups of two: each can reach its own quorum of two.
		reason, err := check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 4, MinGroups: 2, PerGroupQuorum: true, Groups: []string{"external", "internal"}})
		require.NoError(t, err)
		require.Empty(t, reason)
		// One of the two named groups has a single provider, so it cannot.
		reason, err = check(common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 3, MinGroups: 2, PerGroupQuorum: true, Groups: []string{"external", common.DefaultProviderGroup}})
		require.Error(t, err)
		require.NotEmpty(t, reason)
	})
}

// TestCrossValidationGroups_ProvidersOutsideTheNamedGroupsAreLeftOutOfTheRequest: the providers of
// every other group are excluded from the request the way router-providers-block excludes a named
// provider, on every extension route.
func TestCrossValidationGroups_ProvidersOutsideTheNamedGroupsAreLeftOutOfTheRequest(t *testing.T) {
	srv := newCapacityTestServer(t, map[string]string{
		"own-1": "internal", "own-2": "internal", "out-1": "external", "out-2": "external", "plain": "",
	})

	outside := srv.sessionManager.ProvidersOutsideGroups([]string{"external"})
	require.Equal(t, []string{"own-1", "own-2", "plain"}, outside)
	require.Equal(t, []string{"out-1", "out-2", "own-1", "own-2"}, srv.sessionManager.ProvidersOutsideGroups([]string{common.DefaultProviderGroup}))
	require.Empty(t, srv.sessionManager.ProvidersOutsideGroups([]string{"external", "internal", common.DefaultProviderGroup}))

	usedProviders := routersession.NewUsedProviders(nil)
	archive := routersession.NewRouterKey([]string{"archive"})
	// One route exists before the exclusion and one is opened after it.
	usedProviders.AddUnwantedAddresses("someone-else", archive)
	usedProviders.ExcludeProviders(outside)

	for _, key := range []routersession.RouterKey{routersession.GetEmptyRouterKey(), archive, routersession.NewRouterKey([]string{"debug"})} {
		unwanted := usedProviders.GetUnwantedProvidersToSend(key)
		for _, provider := range outside {
			require.Contains(t, unwanted, provider, "route %s", key.String())
		}
		require.NotContains(t, unwanted, "out-1")
		require.NotContains(t, unwanted, "out-2")
	}
	// It is the caller's own exclusion, like router-providers-block.
	require.Len(t, usedProviders.CallerBlockedProviders(), 3)
}
