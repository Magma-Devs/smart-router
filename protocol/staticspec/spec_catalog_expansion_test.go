package staticspec

import (
	"bytes"
	"context"
	"encoding/json"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
)

// exampleSpecs is the repository's example specs, loaded as a bundle: chains that share parents
// (COSMOSHUB over COSMOSSDK50 over COSMOSSDK; BASE, ARBITRUM and SEP1 over ETH1).
const exampleSpecs = "../../specs"

// The router's endpoints boot at once from one catalog (MAG-5601). Each expands its own copy of its
// chain and the specs it imports, so none writes what another reads (go test -race), and the
// catalog stays as it loaded.
func TestLoadSpecFromCatalog_EndpointsBootingAtOnceExpandTheirOwnCopy(t *testing.T) {
	catalog, err := LoadSpecCatalog(context.Background(), exampleSpecs, nil, "", "")
	require.NoError(t, err)
	before, err := json.Marshal(catalog.Specs)
	require.NoError(t, err)

	endpoints := []routersession.RPCEndpoint{
		{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest},
		{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceTendermintRPC},
		{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceGrpc},
		{ChainID: "COSMOSHUBT", ApiInterface: spectypes.APIInterfaceRest},
		{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC},
		{ChainID: "BASE", ApiInterface: spectypes.APIInterfaceJsonRPC},
		{ChainID: "ARBITRUM", ApiInterface: spectypes.APIInterfaceJsonRPC},
		{ChainID: "SEP1", ApiInterface: spectypes.APIInterfaceJsonRPC},
	}
	var wg sync.WaitGroup
	for _, endpoint := range endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			chainParser, err := chainlib.NewChainParser(endpoint.ApiInterface)
			if !assert.NoError(t, err) {
				return
			}
			_, err = LoadSpecFromCatalog(chainParser, catalog, endpoint)
			assert.NoError(t, err, endpoint.ChainID)
		}()
	}
	wg.Wait()

	after, err := json.Marshal(catalog.Specs)
	require.NoError(t, err)
	require.True(t, bytes.Equal(before, after), "expansion wrote the catalog: %d bytes of JSON before, %d after", len(before), len(after))
}

// The copy expands to what the catalog itself would: every example chain, expanded over its copy,
// is the chain expanded over a catalog of its own, as each endpoint decoded before the catalog.
func TestExpansionCopy_ExpandsAsAFreshCatalogWould(t *testing.T) {
	shared, err := LoadSpecCatalog(context.Background(), exampleSpecs, nil, "", "")
	require.NoError(t, err)
	chains := make([]string, 0, len(shared.Specs))
	for chainID := range shared.Specs {
		chains = append(chains, chainID)
	}
	sort.Strings(chains)

	for _, chainID := range chains {
		t.Run(chainID, func(t *testing.T) {
			fresh, err := LoadSpecCatalog(context.Background(), exampleSpecs, nil, "", "")
			require.NoError(t, err)
			want, err := speckeeper.ExpandSpecWithDependencies(fresh.Specs, chainID)
			require.NoError(t, err)

			copied, err := expansionCopy(shared.Specs, chainID)
			require.NoError(t, err)
			got, err := speckeeper.ExpandSpecWithDependencies(copied, chainID)
			require.NoError(t, err)

			wantJSON, err := json.Marshal(want)
			require.NoError(t, err)
			gotJSON, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, string(wantJSON), string(gotJSON))
		})
	}
}
