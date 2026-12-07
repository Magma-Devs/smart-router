package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258: the specs name hundreds of route words of 16 or more characters, and a request that
// matches no api often still names one: a GET to a path the spec serves over POST (Tron's wallet
// apis), or a path the spec does not list under a route it does. A route word the chain's spec names
// on the interface is kept in the label, so two such requests to two apis stay apart; a value beside
// it is still replaced. The words are real segments of the specs' REST paths, and each label is the
// one a GET to the POST api, or the unlisted path, is given.
func TestAnUnmatchedPathKeepsTheRouteWordsItsChainsSpecNames(t *testing.T) {
	m := newTestMetricsManager(t)
	rest := spectypes.APIInterfaceRest
	m.RegisterRouteWords("TRX", rest, []string{"wallet", "gettriggerinputforshieldedtrc20contract", "getdelegatedresourceaccountindexv2"})
	m.RegisterRouteWords("TON", rest, []string{"api", "v2", "getMasterchainInfo"})
	m.RegisterRouteWords("COSMOSHUB", rest, []string{"cosmos", "distribution", "v1beta1", "delegators", "withdraw_address"})

	for _, tc := range []struct{ spec, raw, label string }{
		{"TRX", "/wallet/gettriggerinputforshieldedtrc20contract", "/wallet/gettriggerinputforshieldedtrc20contract"},
		{"TRX", "/wallet/getdelegatedresourceaccountindexv2", "/wallet/getdelegatedresourceaccountindexv2"},
		{"TON", "/api/v2/getMasterchainInfo/shards", "/api/v2/getMasterchainInfo/shards"},
		// The route word stays and the address beside it is replaced.
		{"COSMOSHUB", "/cosmos/distribution/v1beta1/delegators/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"},
		// Words are the chain's own: TON's word is a value on TRX.
		{"TRX", "/api/v2/getMasterchainInfo", "/api/v2/{}"},
		{"TRX", "/wallet/getsomethingnospecnames", "/wallet/{}"},
	} {
		require.Equal(t, defaultName(tc.label), m.normalizeMethodLabelFor(tc.spec, rest, defaultName(tc.raw)), "%s %s", tc.spec, tc.raw)
	}
}

// Words are kept per interface: a word registered for one interface is a value on another.
func TestRouteWordsAreTheInterfaces(t *testing.T) {
	m := newTestMetricsManager(t)
	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, []string{"consensus_params"})
	require.Equal(t, defaultName("/{}/x"),
		m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceRest, defaultName("/consensus_params/x")))

	m.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceRest, []string{"consensus_params"})
	require.Equal(t, defaultName("/consensus_params/x"),
		m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceRest, defaultName("/consensus_params/x")))
}

// A chain registered twice (one call per endpoint of the chain) keeps the words of both calls.
func TestRegisteringRouteWordsAgainAddsToThem(t *testing.T) {
	m := newTestMetricsManager(t)
	rest := spectypes.APIInterfaceRest
	m.RegisterRouteWords("TON", rest, []string{"getMasterchainInfo"})
	m.RegisterRouteWords("TON", rest, []string{"getShardBlockProof"})

	require.Equal(t, defaultName("/getMasterchainInfo/x"), m.normalizeMethodLabelFor("TON", rest, defaultName("/getMasterchainInfo/x")))
	require.Equal(t, defaultName("/getShardBlockProof/x"), m.normalizeMethodLabelFor("TON", rest, defaultName("/getShardBlockProof/x")))
}

// RegisterRouteWords on a nil manager, as a router without metrics has, does nothing.
func TestRegisterRouteWordsOnANilManager(t *testing.T) {
	var m *SmartRouterMetricsManager
	require.NotPanics(t, func() { m.RegisterRouteWords("TON", spectypes.APIInterfaceRest, []string{"getMasterchainInfo"}) })
}
