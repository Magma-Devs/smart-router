package chainlib

import (
	"net/http"
	"testing"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-5258: the metrics keep a REST route word of 16 or more characters in an unmatched path's
// label only when the chain's spec names it, so RouteWords must give every literal segment of
// the spec's REST paths: api names and internal paths, from every REST collection, a disabled one
// included, and never a {placeholder} or another interface's method name.
func TestRouteWordsAreTheLiteralSegmentsOfTheSpecsRESTPaths(t *testing.T) {
	parser, err := NewRestChainParser()
	require.NoError(t, err)
	api := func(name string) *spectypes.Api { return &spectypes.Api{Enabled: true, Name: name, ComputeUnits: 10} }
	parser.SetSpec(spectypes.Spec{
		Enabled: true,
		Index:   "ROUTEWORDS",
		ApiCollections: []*spectypes.ApiCollection{
			{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodPost},
				Apis:           []*spectypes.Api{api("/wallet/gettriggerinputforshieldedtrc20contract")},
			},
			{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet, InternalPath: "/indexer"},
				Apis:           []*spectypes.Api{api("/cosmos/distribution/v1beta1/delegators/{delegator_address}/withdraw_address")},
			},
			{
				Enabled:        false,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet},
				Apis:           []*spectypes.Api{api("/api/v2/getMasterchainInfo")},
			},
			{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, Type: http.MethodPost},
				Apis:           []*spectypes.Api{api("eth_getBlockByNumber")},
			},
		},
	})

	require.Equal(t, []string{
		"api", "cosmos", "delegators", "distribution", "getMasterchainInfo", "gettriggerinputforshieldedtrc20contract",
		"indexer", "v1beta1", "v2", "wallet", "withdraw_address",
	}, RouteWords(parser))
}

func TestRouteWordsOfAParserWithNoSpecAreNone(t *testing.T) {
	parser, err := NewRestChainParser()
	require.NoError(t, err)
	require.Nil(t, RouteWords(parser))
	require.Nil(t, RouteWords(nil))
}
