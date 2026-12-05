package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258: the specs name hundreds of REST route words of 16 or more characters, and a request
// that matches no api often still names one (a GET to a POST api, a trailing slash the template
// lacks). A route word the chain's spec names is kept in the label, so two such requests to two
// different apis stay apart; a value beside it is still replaced. The words are real segments of
// the specs' REST paths.
func TestAnUnmatchedPathKeepsTheRouteWordsItsChainsSpecNames(t *testing.T) {
	m := newTestMetricsManager(t)
	m.RegisterRouteWords("TRX", []string{"wallet", "gettriggerinputforshieldedtrc20contract", "getdelegatedresourceaccountindexv2"})
	m.RegisterRouteWords("TON", []string{"getMasterchainInfo"})
	m.RegisterRouteWords("COSMOSHUB", []string{"cosmos", "distribution", "v1beta1", "delegators", "withdraw_address"})

	for _, tc := range []struct{ spec, raw, label string }{
		{"TRX", "/wallet/gettriggerinputforshieldedtrc20contract/", "/wallet/gettriggerinputforshieldedtrc20contract/"},
		{"TRX", "/wallet/getdelegatedresourceaccountindexv2", "/wallet/getdelegatedresourceaccountindexv2"},
		{"TON", "/api/v2/getMasterchainInfo/", "/api/v2/getMasterchainInfo/"},
		// The route word stays and the address beside it is replaced.
		{"COSMOSHUB", "/cosmos/distribution/v1beta1/delegators/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"},
		// Words are the chain's own: TON's word is a value on TRX.
		{"TRX", "/api/v2/getMasterchainInfo/", "/api/v2/{}/"},
		{"TRX", "/wallet/getsomethingnospecnames", "/wallet/{}"},
	} {
		require.Equal(t, defaultName(tc.label), m.normalizeMethodLabel(tc.spec, spectypes.APIInterfaceRest, defaultName(tc.raw)), "%s %s", tc.spec, tc.raw)
	}
}

// A chain registered twice (one call per endpoint of the chain) keeps the words of both calls.
func TestRegisteringRouteWordsAgainAddsToThem(t *testing.T) {
	m := newTestMetricsManager(t)
	m.RegisterRouteWords("TON", []string{"getMasterchainInfo"})
	m.RegisterRouteWords("TON", []string{"getShardBlockProof"})

	require.Equal(t, defaultName("/getMasterchainInfo/x"), m.normalizeMethodLabel("TON", spectypes.APIInterfaceRest, defaultName("/getMasterchainInfo/x")))
	require.Equal(t, defaultName("/getShardBlockProof/x"), m.normalizeMethodLabel("TON", spectypes.APIInterfaceRest, defaultName("/getShardBlockProof/x")))
}

// RegisterRouteWords on a nil manager, as a router without metrics has, does nothing.
func TestRegisterRouteWordsOnANilManager(t *testing.T) {
	var m *SmartRouterMetricsManager
	require.NotPanics(t, func() { m.RegisterRouteWords("TON", []string{"getMasterchainInfo"}) })
}
