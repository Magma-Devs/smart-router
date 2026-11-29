package common

import (
	"testing"

	"github.com/stretchr/testify/assert"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// jsonRPCSpecServing is a spec with one JSON-RPC collection, enabled or not, holding eth_chainId and
// eth_sendRawTransaction, the second enabled or not.
func jsonRPCSpecServing(index string, collectionEnabled, sendRawTransactionEnabled bool) spectypes.Spec {
	return spectypes.Spec{
		Index:   index,
		Enabled: true,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        collectionEnabled,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, Type: "POST"},
			Apis: []*spectypes.Api{
				{Name: "eth_chainId", Enabled: true},
				{Name: "eth_sendRawTransaction", Enabled: sendRawTransactionEnabled},
			},
		}},
	}
}

// A chain serves EVM JSON-RPC by its family (EVM, Quai) or by its spec: one that enables
// eth_sendRawTransaction, whatever the chain's family. Sei is of the Cosmos SDK family and its node
// answers a duplicate with geth's -32000 "already known", so the EVM node software's rows are read
// on it; keyed by family, its re-sent write was blamed on the node and not pinned (MAG-5489). A chain
// no family covers gets them the same way, with no list to update.
func TestChainScopeOf_AChainServesEVMJSONRPCByItsFamilyOrItsSpec(t *testing.T) {
	RegisterChainFamilies(specsImporting(map[string][]string{
		"IBC": nil, "TRX": nil, "ETH1": nil,
		"SCOPEEVMONCOSMOS": {"IBC"}, "SCOPETRONEVMOFF": {"TRX"}, "SCOPECOSMOSOFF": {"IBC"}, "SCOPEEVMREADONLY": {"ETH1"},
	}))
	RegisterEVMJSONRPCChain(jsonRPCSpecServing("SCOPEEVMONCOSMOS", true, true))
	RegisterEVMJSONRPCChain(jsonRPCSpecServing("SCOPENOFAMILY", true, true))
	// TRX lists eth_sendRawTransaction disabled.
	RegisterEVMJSONRPCChain(jsonRPCSpecServing("SCOPETRONEVMOFF", true, false))
	RegisterEVMJSONRPCChain(jsonRPCSpecServing("SCOPECOSMOSOFF", false, true))
	// HYPERLIQUID's spec lists EVM reads only.
	RegisterEVMJSONRPCChain(jsonRPCSpecServing("SCOPEEVMREADONLY", true, false))

	for _, tc := range []struct {
		chainID string
		want    ChainScope
	}{
		{"SCOPEEVMONCOSMOS", ChainScope{Family: ChainFamilyCosmosSDK, ServesEVMJSONRPC: true}},
		{"SCOPENOFAMILY", ChainScope{Family: ChainFamilyUnknown, ServesEVMJSONRPC: true}},
		{"SCOPETRONEVMOFF", ChainScope{Family: ChainFamilyTron, ServesEVMJSONRPC: false}},
		{"SCOPECOSMOSOFF", ChainScope{Family: ChainFamilyCosmosSDK, ServesEVMJSONRPC: false}},
		// An EVM chain serves EVM JSON-RPC whatever its spec lists, so no EVM chain loses the rows.
		{"SCOPEEVMREADONLY", ChainScope{Family: ChainFamilyEVM, ServesEVMJSONRPC: true}},
		// A chain whose spec has not loaded is scoped by its family.
		{"ETH1", ChainScope{Family: ChainFamilyEVM, ServesEVMJSONRPC: true}},
		{"QUAI", ChainScope{Family: ChainFamilyQuai, ServesEVMJSONRPC: true}},
		{"SOLANA", ChainScope{Family: ChainFamilySolana, ServesEVMJSONRPC: false}},
		{"SCOPENEVERLOADED", ChainScope{Family: ChainFamilyUnknown, ServesEVMJSONRPC: false}},
		{"", ChainScope{Family: ChainFamilyUnknown, ServesEVMJSONRPC: false}},
	} {
		scope := ChainScopeOf(tc.chainID)
		assert.Equal(t, tc.want, scope, "%q", tc.chainID)
		want := RouterErrorUnknown
		if tc.want.ServesEVMJSONRPC {
			want = RouterErrorChainTxAlreadyKnown
		}
		assert.Same(t, want, ClassifyErrorIn(nil, scope, TransportJsonRPC, -32000, "already known"), "%q", tc.chainID)
	}

	// A spec loaded again replaces what the last one said.
	RegisterEVMJSONRPCChain(jsonRPCSpecServing("SCOPENOFAMILY", true, false))
	assert.False(t, ChainScopeOf("SCOPENOFAMILY").ServesEVMJSONRPC, "eth_sendRawTransaction disabled on reload")
}

// FamilyScope is how a caller that knows only the family classifies: EVM and Quai serve EVM
// JSON-RPC, every other family does not.
func TestFamilyScope_EVMAndQuaiServeEVMJSONRPC(t *testing.T) {
	assert.Equal(t, ChainScope{Family: ChainFamilyEVM, ServesEVMJSONRPC: true}, FamilyScope(ChainFamilyEVM))
	assert.Equal(t, ChainScope{Family: ChainFamilyQuai, ServesEVMJSONRPC: true}, FamilyScope(ChainFamilyQuai))
	for _, family := range []ChainFamily{ChainFamilySolana, ChainFamilyCosmosSDK, ChainFamilySubstrate, ChainFamilyTron, ChainFamilyVeChain, ChainFamilyUnknown} {
		assert.Equal(t, ChainScope{Family: family}, FamilyScope(family), "%s", family)
	}
}
