package rpcsmartrouter

import (
	"context"
	"net/http"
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
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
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

// The tests below send a request through a real router over real upstreams (SendRelay, so
// ProcessRelaySend and the selection run as in production) and count the requests each upstream
// received. They are what holds the exclusion in ProcessRelaySend in place: the tests above check
// its parts one by one and pass without it.

// groupsUpstream is one provider of the fleet below: its name, its group-label, and how it answers.
// A nil handler is a provider that refuses connections.
type groupsUpstream struct {
	name, group string
	handler     http.HandlerFunc
}

// groupsFleet is two of the customer's own nodes, two outside sources and one provider with no
// label as primaries, and one backup of each named group. Every one answers the same balance,
// except the ones faults replaces.
func groupsFleet(faults map[string]http.HandlerFunc) (primaries, backups []groupsUpstream) {
	answer := relayEndReply(http.StatusOK, relayEndBalance, 0)
	primaries = []groupsUpstream{
		{"own-1", "internal", answer}, {"own-2", "internal", answer},
		{"out-1", "external", answer}, {"out-2", "external", answer},
		{"plain", "", answer},
	}
	backups = []groupsUpstream{{"bk-int", "internal", answer}, {"bk-ext", "external", answer}}
	for _, tier := range [][]groupsUpstream{primaries, backups} {
		for i := range tier {
			if fault, replaced := faults[tier[i].name]; replaced {
				tier[i].handler = fault
			}
		}
	}
	return primaries, backups
}

// newGroupsServer is a real router over groupsFleet(faults), each upstream under its group-label, and
// the count of requests each upstream received, by name.
func newGroupsServer(t *testing.T, faults map[string]http.HandlerFunc) (*RPCSmartRouterServer, func() map[string]int64) {
	t.Helper()
	primaries, backups := groupsFleet(faults)
	rand.InitRandomSeed()
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	hits := map[string]*atomic.Int64{}
	var configured []string
	tier := func(upstreams []groupsUpstream) map[uint64]*routersession.ConsumerSessionsWithProvider {
		providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
		for i, upstream := range upstreams {
			counter := &atomic.Int64{}
			hits[upstream.name] = counter
			node := relayEndNode{name: upstream.name}
			if handler := upstream.handler; handler != nil {
				node.handler = func(w http.ResponseWriter, r *http.Request) {
					counter.Add(1)
					handler(w, r)
				}
			}
			provider, _ := relayEndProvider(t, node)
			provider.GroupLabel = upstream.group
			providers[uint64(i)] = provider
			configured = append(configured, upstream.name)
		}
		return providers
	}
	require.NoError(t, csm.UpdateAllProviders(1, tier(primaries), tier(backups)))
	csm.SetConfiguredProviderNames(configured)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	server := &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        ethJsonRPCParser(t),
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}
	return server, func() map[string]int64 {
		asked := map[string]int64{}
		for name, counter := range hits {
			if count := counter.Load(); count > 0 {
				asked[name] = count
			}
		}
		return asked
	}
}

// groupsRequest is the headers of a cross-validated request that names its groups; groups "" sends
// no groups header.
func groupsRequest(maxParticipants, agreementThreshold int, groups string) []pairingtypes.Metadata {
	headers := relayEndCrossValidate(maxParticipants, agreementThreshold)
	if groups != "" {
		headers = append(headers, pairingtypes.Metadata{Name: common.CROSS_VALIDATION_HEADER_GROUPS, Value: groups})
	}
	return headers
}

// TestCrossValidationGroups_EndToEnd_OnlyTheNamedGroupsAreAsked: of five primaries and two backups,
// a request that names a group reaches the providers of that group and no other. Selection among
// five is by chance, so the request is repeated: without the exclusion two of five would be the two
// outside sources once in ten, never twenty times running.
func TestCrossValidationGroups_EndToEnd_OnlyTheNamedGroupsAreAsked(t *testing.T) {
	read := captureRelayEnds(t)
	server, asked := newGroupsServer(t, nil)

	const rounds = 20
	for round := range rounds {
		guid := uint64(6_214_100 + round)
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, groupsRequest(2, 2, "external")...)
		require.NoError(t, err, "round %d", round)
		require.JSONEq(t, relayEndBalance, string(result.Reply.Data))
		_, cv := relayEndRound(t, onlyRelayEnd(t, read(), guid))
		require.Equal(t, []any{"external"}, cv["groups"], "relay_end names the groups the caller named")
		require.Equal(t, float64(2), cv["asked"])
	}
	require.Equal(t, map[string]int64{"out-1": rounds, "out-2": rounds}, asked(), "only the outside sources were asked, every time")

	// Two named groups: every provider of both, and nobody else.
	const guid = 6_214_190
	_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, groupsRequest(4, 4, " internal , external")...)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"out-1": rounds + 1, "out-2": rounds + 1, "own-1": 1, "own-2": 1}, asked())
	_, cv := relayEndRound(t, onlyRelayEnd(t, read(), guid))
	require.Equal(t, []any{"internal", "external"}, cv["groups"])
}

// TestCrossValidationGroups_EndToEnd_AFailingProviderBringsInNoOtherGroup: when a provider of the
// named group fails, by an error status, a node error or a refused connection, the request fails or
// is served by the numbers, and no provider of another group, primary or backup, is asked in its place.
func TestCrossValidationGroups_EndToEnd_AFailingProviderBringsInNoOtherGroup(t *testing.T) {
	faults := map[string]http.HandlerFunc{
		"an error status":      relayEndReply(http.StatusInternalServerError, "internal error", 0),
		"a node error":         relayEndReply(http.StatusOK, relayEndNodeDown, 0),
		"a refused connection": nil,
	}
	outsideOnly := func(t *testing.T, asked map[string]int64) {
		t.Helper()
		for name := range asked {
			require.Contains(t, []string{"out-1", "out-2"}, name, "a provider outside the named group was asked: %v", asked)
		}
	}
	guid := uint64(6_214_200)
	for name, fault := range faults {
		t.Run("one of the two fails with "+name, func(t *testing.T) {
			server, asked := newGroupsServer(t, map[string]http.HandlerFunc{"out-1": fault})
			// Two of two have to agree, and one fails: the request fails.
			guid++
			_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, groupsRequest(2, 2, "external")...)
			require.Error(t, err)
			outsideOnly(t, asked())
			require.Equal(t, int64(1), asked()["out-2"])
			// One of two is enough: the healthy one of the group answers.
			guid++
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, groupsRequest(2, 1, "external")...)
			require.NoError(t, err)
			require.JSONEq(t, relayEndBalance, string(result.Reply.Data))
			outsideOnly(t, asked())
		})
		t.Run("both fail with "+name, func(t *testing.T) {
			server, asked := newGroupsServer(t, map[string]http.HandlerFunc{"out-1": fault, "out-2": fault})
			for _, numbers := range [][2]int{{1, 1}, {2, 1}, {2, 2}} {
				guid++
				_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, groupsRequest(numbers[0], numbers[1], "external")...)
				require.Error(t, err, "%d of %d", numbers[1], numbers[0])
				outsideOnly(t, asked())
			}
		})
	}
}

// TestCrossValidationGroups_EndToEnd_ARefusedRequestAsksNobody: a request the named groups cannot
// fill is refused before any provider is asked, and its refusal and its relay_end both say which
// groups it named.
func TestCrossValidationGroups_EndToEnd_ARefusedRequestAsksNobody(t *testing.T) {
	read := captureRelayEnds(t)
	server, asked := newGroupsServer(t, nil)

	for i, groups := range []string{"external", "nobody"} {
		guid := uint64(6_214_300 + i)
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, groupsRequest(3, 2, groups)...)
		require.Error(t, err)
		require.Equal(t, common.CrossValidationReasonInsufficientCapacity, result.CrossValidationFailureReason)
		require.Contains(t, err.Error(), "groups:"+groups, "the refusal names the groups its count is of")
		outcome, cv := relayEndRound(t, onlyRelayEnd(t, read(), guid))
		require.Equal(t, relayOutcomeRejectedBeforeDispatch, outcome)
		require.Equal(t, []any{groups}, cv["groups"])
		require.Equal(t, float64(0), cv["asked"])
	}
	require.Empty(t, asked(), "nobody was asked")
}

// TestCrossValidationGroups_EndToEnd_WithoutTheHeaderNothingChanges: the same fleet without the
// header asks every primary, and neither relay_end nor a refusal carries a groups field.
func TestCrossValidationGroups_EndToEnd_WithoutTheHeaderNothingChanges(t *testing.T) {
	read := captureRelayEnds(t)
	server, asked := newGroupsServer(t, nil)

	const served = 6_214_400
	_, err := sendRelayEnd(t, server, served, relayEndShortWait, "", relayEndRead, groupsRequest(5, 5, "")...)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"own-1": 1, "own-2": 1, "out-1": 1, "out-2": 1, "plain": 1}, asked())
	_, cv := relayEndRound(t, onlyRelayEnd(t, read(), served))
	require.NotContains(t, cv, "groups")

	const refused = 6_214_401
	_, err = sendRelayEnd(t, server, refused, relayEndShortWait, "", relayEndRead, groupsRequest(6, 2, "")...)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "groups:")
	_, cv = relayEndRound(t, onlyRelayEnd(t, read(), refused))
	require.NotContains(t, cv, "groups")
}
