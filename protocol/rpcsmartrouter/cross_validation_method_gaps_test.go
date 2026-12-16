package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// MAG-5857: a node url's methods list keeps a method off a provider, and the request-time capacity guard
// counts only the providers with a url for the request's method. max-participants: primary and all count
// the same providers, so a methods list alone never leaves them unmet, and the startup prediction counts
// per method.

// restrictedPrimary is fleetTestPrimary whose only url lists methods.
func restrictedPrimary(name, url string, methods ...string) *routersession.RPCStaticProviderEndpoint {
	provider := fleetTestPrimary(name, "", url)
	provider.NodeUrls[0].Methods = methods
	return provider
}

const methodGapsBalanceRequest = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x00000000000000000000000000000000000000c1","latest"]}`

// max-participants: primary counts the primaries that can take the request's method. Three primaries,
// one restricted to eth_call: an eth_getBalance needs the other two, and gets them. Counted as every
// configured primary, primary asked for three while only two could take the method, and the guard
// refused every such request.
func TestCrossValidationPrimary_CountsThePrimariesWithAUrlForTheMethod(t *testing.T) {
	p1, p1Calls := countingBalanceUpstream(t)
	p2, p2Calls := countingBalanceUpstream(t)
	p3, p3Calls := countingBalanceUpstream(t)
	server := bootParticipantsTestEndpoint(t, "primary",
		[]*routersession.RPCStaticProviderEndpoint{fleetTestPrimary("sim-1", "", p1.URL), fleetTestPrimary("sim-2", "", p2.URL), restrictedPrimary("sim-3", p3.URL, "eth_call")}, nil)
	ctx := context.Background()

	params, applies := server.crossValidationResolver.Resolve("ETH1", "jsonrpc", "eth_getBalance", common.CrossValidationParams{}, false)
	require.True(t, applies)
	require.Equal(t, 2, params.MaxParticipants, "primary = the two primaries with a url for eth_getBalance")
	reason, err := server.validateCrossValidationCapacity(ctx, relaycore.CrossValidation, &params, "", nil, "eth_getBalance")
	require.NoError(t, err)
	require.Empty(t, reason)

	for i := range 5 {
		result, err := server.SendRelay(ctx, "", methodGapsBalanceRequest, http.MethodPost, "", "", nil, nil)
		require.NoError(t, err, "request %d", i)
		require.NotNil(t, result)
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, [3]int64{5, 5, 0}, [3]int64{p1Calls.Load(), p2Calls.Load(), p3Calls.Load()},
			"[sim-1, sim-2, sim-3] eth_getBalance calls: sim-3's url lists only eth_call")
	}, 5*time.Second, 10*time.Millisecond)
}

// max-participants: all counts the primaries and the backups that can take the request's method. Two
// primaries and two backups, one backup restricted to eth_call: an eth_getBalance needs three, and the
// restricted backup is not asked.
func TestCrossValidationAll_CountsTheProvidersWithAUrlForTheMethod(t *testing.T) {
	p1, p1Calls := countingBalanceUpstream(t)
	p2, p2Calls := countingBalanceUpstream(t)
	b1, b1Calls := countingBalanceUpstream(t)
	b2, b2Calls := countingBalanceUpstream(t)
	server := bootParticipantsTestEndpoint(t, "all",
		[]*routersession.RPCStaticProviderEndpoint{fleetTestPrimary("sim-1", "", p1.URL), fleetTestPrimary("sim-2", "", p2.URL)},
		[]*routersession.RPCStaticProviderEndpoint{restrictedPrimary("backup-1", b1.URL, "eth_call"), fleetTestPrimary("backup-2", "", b2.URL)})
	ctx := context.Background()

	params, applies := server.crossValidationResolver.Resolve("ETH1", "jsonrpc", "eth_getBalance", common.CrossValidationParams{}, false)
	require.True(t, applies)
	require.Equal(t, 3, params.MaxParticipants, "all = 2 primaries + the backup with a url for eth_getBalance")
	reason, err := server.validateCrossValidationCapacity(ctx, relaycore.CrossValidation, &params, "", nil, "eth_getBalance")
	require.NoError(t, err)
	require.Empty(t, reason)

	result, err := server.SendRelay(ctx, "", methodGapsBalanceRequest, http.MethodPost, "", "", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, [4]int64{1, 1, 0, 1}, [4]int64{p1Calls.Load(), p2Calls.Load(), b1Calls.Load(), b2Calls.Load()},
			"[sim-1, sim-2, backup-1, backup-2] eth_getBalance calls: backup-1's url lists only eth_call")
	}, 5*time.Second, 10*time.Millisecond)
}

// Resolve gives "primary" and "all" per method once SetMethodGaps is wired, and leaves a number alone.
func TestCrossValidationResolver_PrimaryAndAllResolvePerMethod(t *testing.T) {
	primary := fleetTestPolicy("eth_getBalance", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsPrimary}})
	all := fleetTestPolicy("eth_getCode", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsAll}})
	numeric := fleetTestPolicy("eth_call", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: new(4)}})
	resolver := fleetTestResolver(t, primary, all, numeric)
	resolver.SetParticipantCounts(4, 6)
	resolve := func(method string) int {
		params, applies := resolver.Resolve("ETH1", "jsonrpc", method, common.CrossValidationParams{}, false)
		require.True(t, applies, method)
		return params.MaxParticipants
	}
	require.Equal(t, [3]int{4, 6, 4}, [3]int{resolve("eth_getBalance"), resolve("eth_getCode"), resolve("eth_call")}, "before SetMethodGaps")

	resolver.SetMethodGaps(func(method, _ string, _ []string) (map[string]int, int) {
		switch method {
		case "eth_getBalance":
			return map[string]int{"eu": 1}, 0
		case "eth_getCode":
			return map[string]int{"eu": 1}, 1
		case "eth_call":
			return map[string]int{"eu": 2}, 0
		}
		return nil, 0
	})
	require.Equal(t, 3, resolve("eth_getBalance"), "primary: 4 primaries, one without a url for the method")
	require.Equal(t, 4, resolve("eth_getCode"), "all: 4 primaries and 2 backups, one of each without a url for the method")
	require.Equal(t, 4, resolve("eth_call"), "a number is the operator's, whatever the methods lists")
}

// The startup prediction counts each policy's own method's candidates, as the request-time guard does:
// a number above the primaries that can take the method is predicted, and so is a min-groups only the
// groups with a url for the method cannot meet. primary is met.
func TestCrossValidationShortfall_CountsTheMethodsCandidates(t *testing.T) {
	parser := fleetTestParser(t)
	balanceGap := func(byGroup map[string]int) func(string, string, []string) (map[string]int, int) {
		return func(method, _ string, _ []string) (map[string]int, int) {
			if method == "eth_getBalance" {
				return byGroup, 0
			}
			return nil, 0
		}
	}

	t.Run("a number above the primaries with a url for the method", func(t *testing.T) {
		threePrimaries := map[string][]string{common.DefaultProviderGroup: {"sim-1", "sim-2", "sim-3"}}
		resolver := fleetTestResolver(t, fleetTestPolicy("eth_getBalance", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: new(3)}}))
		resolver.SetParticipantCounts(3, 3)
		requiredProviders, _ := crossValidationShortfall(resolver, "ETH1", "jsonrpc", groupSizesOf(threePrimaries))
		require.Zero(t, requiredProviders, "premise: counted without the methods lists, three primaries meet 3")

		resolver.SetMethodGaps(balanceGap(map[string]int{common.DefaultProviderGroup: 1}))
		requiredProviders, _ = crossValidationShortfall(resolver, "ETH1", "jsonrpc", groupSizesOf(threePrimaries))
		require.Equal(t, 3, requiredProviders)
		advisory, err := validateCrossValidationFleet(resolver, parser, "ETH1", "jsonrpc", threePrimaries, threePrimaries)
		require.NoError(t, err)
		require.NotNil(t, advisory)
		require.True(t, advisory.configuredShort, "the configured primaries fall short too: the policy or the lists must change")
	})
	t.Run("primary is met", func(t *testing.T) {
		threePrimaries := map[string][]string{common.DefaultProviderGroup: {"sim-1", "sim-2", "sim-3"}}
		resolver := fleetTestResolver(t, fleetTestPolicy("eth_getBalance", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsPrimary}}))
		resolver.SetParticipantCounts(3, 3)
		resolver.SetMethodGaps(balanceGap(map[string]int{common.DefaultProviderGroup: 1}))
		advisory, err := validateCrossValidationFleet(resolver, parser, "ETH1", "jsonrpc", threePrimaries, threePrimaries)
		require.NoError(t, err)
		require.Nil(t, advisory)
	})
	t.Run("all counts the backups with a url for the method", func(t *testing.T) {
		// Three configured primaries, two verified, and two backups, one without a url for the method:
		// all is 3 + 1 = 4, and the verified primaries and the backup that can take the method are 3.
		verified := map[string][]string{common.DefaultProviderGroup: {"sim-1", "sim-2"}}
		resolver := fleetTestResolver(t, fleetTestPolicy("eth_getBalance", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsAll}}))
		resolver.SetParticipantCounts(3, 5)
		resolver.SetMethodGaps(func(method, _ string, _ []string) (map[string]int, int) {
			if method == "eth_getBalance" {
				return nil, 1
			}
			return nil, 0
		})
		requiredProviders, _ := crossValidationShortfall(resolver, "ETH1", "jsonrpc", groupSizesOf(verified))
		require.Equal(t, 4, requiredProviders, "refused until the failed primary is admitted")
	})
	t.Run("min-groups counts the groups with a url for the method", func(t *testing.T) {
		twoGroups := map[string][]string{"a": {"sim-1"}, "b": {"sim-2"}}
		resolver := fleetTestResolver(t, fleetTestPolicy("eth_getBalance", CrossValidationPolicy{Enabled: true, AgreementThreshold: Bound{Floor: new(2)}, MaxParticipants: Bound{Floor: new(2)}, MinGroups: Bound{Floor: new(2)}}))
		resolver.SetParticipantCounts(2, 2)
		resolver.SetMethodGaps(balanceGap(map[string]int{"b": 1}))
		_, requiredGroups := crossValidationShortfall(resolver, "ETH1", "jsonrpc", groupSizesOf(twoGroups))
		require.Equal(t, 2, requiredGroups, "group b's only primary has no url for the method")
	})
}
