package statetracker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// A chain added to lava-specs is classified with its parent's rows from the moment the router
// loads it, with no router release: loading the spec registers the family of every spec in the
// catalog, before the parser reads its own (MAG-5246). NEWEVMCHAIN is not in the router's code
// anywhere; it only imports ETH1, and so does its testnet through it.
func TestStaticSpecLoadGivesANewChainItsParentsFamily(t *testing.T) {
	dir := t.TempDir()
	newChain := `{"proposal": {"specs": [
		{"index": "NEWEVMCHAIN", "name": "new evm chain", "enabled": true, "imports": ["ETH1"],
		 "average_block_time": 2000, "api_collections": []},
		{"index": "NEWEVMCHAINT", "name": "new evm chain testnet", "enabled": true, "imports": ["NEWEVMCHAIN"],
		 "average_block_time": 2000, "api_collections": []}
	]}}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "newevmchain.json"), []byte(newChain), 0o600))
	for _, chainID := range []string{"NEWEVMCHAIN", "NEWEVMCHAINT"} {
		_, ok := common.GetChainFamily(chainID)
		require.False(t, ok, "%s has a family before its spec loads", chainID)
	}

	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	err = RegisterForSpecUpdatesOrSetStaticSpecsWithToken(
		context.Background(),
		chainParser,
		[]string{"../../specs/", dir},
		routersession.RPCEndpoint{ChainID: "NEWEVMCHAINT", ApiInterface: spectypes.APIInterfaceJsonRPC},
		"", "",
	)
	require.NoError(t, err)

	for _, chainID := range []string{"NEWEVMCHAIN", "NEWEVMCHAINT"} {
		family, ok := common.GetChainFamily(chainID)
		require.True(t, ok, "%s has no family after its spec loaded", chainID)
		require.Equal(t, common.ChainFamilyEVM, family, chainID)
	}
	// The rest of the catalog loaded beside it is registered too.
	require.Equal(t, common.ChainFamilyEVM, common.GetChainFamilyOrDefault("ARBITRUMN"), "ARBITRUMN imports ARBITRUM, which imports ETH1")
	require.Equal(t, common.ChainFamilyCosmosSDK, common.GetChainFamilyOrDefault("COSMOSHUBT"), "COSMOSHUBT reaches IBC through COSMOSHUB")
}

// A chain whose spec enables eth_sendRawTransaction serves EVM JSON-RPC from the moment its spec
// loads, whatever its family: its node writes the EVM node software's words, so the generic rows in
// them are read on it (MAG-5489). EVMONCOSMOS imports COSMOSSDK50 and then ETH1, as Sei does, so it
// is of the Cosmos SDK family and takes ETH1's eth_sendRawTransaction. NEWEVMRPC has no family and
// declares the method itself. EVMWRITESOFF imports the same specs and disables the method, as TRX's
// spec does, so it does not.
func TestStaticSpecLoadRegistersAChainThatServesEVMJSONRPC(t *testing.T) {
	dir := t.TempDir()
	const sendRawTransaction = `{"name": "eth_sendRawTransaction", "enabled": %t, "compute_units": 10,
		"block_parsing": {"parser_arg": ["latest"], "parser_func": "DEFAULT"},
		"category": {"deterministic": false, "stateful": 1, "hanging_api": true}}`
	jsonRPCCollection := func(enabled bool) string {
		return `{"enabled": true, "collection_data": {"api_interface": "jsonrpc", "internal_path": "", "type": "POST", "add_on": ""},
			"apis": [` + fmt.Sprintf(sendRawTransaction, enabled) + `]}`
	}
	specs := `{"proposal": {"specs": [
		{"index": "EVMONCOSMOS", "name": "evm on cosmos", "enabled": true, "imports": ["COSMOSSDK50", "ETH1"],
		 "average_block_time": 400, "api_collections": []},
		{"index": "NEWEVMRPC", "name": "new evm rpc", "enabled": true, "average_block_time": 1000,
		 "api_collections": [` + jsonRPCCollection(true) + `]},
		{"index": "EVMWRITESOFF", "name": "evm writes off", "enabled": true, "imports": ["COSMOSSDK50", "ETH1"],
		 "average_block_time": 400, "api_collections": [` + jsonRPCCollection(false) + `]}
	]}}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "evmrpc.json"), []byte(specs), 0o600))

	for _, tc := range []struct {
		chainID string
		want    common.ChainScope
	}{
		{"EVMONCOSMOS", common.ChainScope{Family: common.ChainFamilyCosmosSDK, ServesEVMJSONRPC: true}},
		{"NEWEVMRPC", common.ChainScope{Family: common.ChainFamilyUnknown, ServesEVMJSONRPC: true}},
		{"EVMWRITESOFF", common.ChainScope{Family: common.ChainFamilyCosmosSDK, ServesEVMJSONRPC: false}},
	} {
		// The registry is the process's: forget what an earlier run of this test recorded (a spec with no
		// collection serves nothing), so the load below is what makes the chain serve EVM JSON-RPC.
		common.RegisterEVMJSONRPCChain(spectypes.Spec{Index: tc.chainID})
		require.False(t, common.ChainScopeOf(tc.chainID).ServesEVMJSONRPC, "%s serves EVM JSON-RPC before its spec loads", tc.chainID)
		chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		err = RegisterForSpecUpdatesOrSetStaticSpecsWithToken(
			context.Background(),
			chainParser,
			[]string{"../../specs/", dir},
			routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: spectypes.APIInterfaceJsonRPC},
			"", "",
		)
		require.NoError(t, err)
		require.Equal(t, tc.want, common.ChainScopeOf(tc.chainID), tc.chainID)
	}
}
