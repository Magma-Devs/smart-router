package staticspec

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/specvalidate"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// lavaSpecsMainDir holds lava-specs main's solana.json, near.json, starknet.json and btc.json as of
// lava-specs 966e7f6, unchanged: each chain with the chains that import it in the same file (SOLANAT
// and SOLANAD; NEART; STRKS; BTCT, BTCT4 and BTCS).
const lavaSpecsMainDir = "testdata/lava-specs-main"

// missingLongTermRowIDs are lava-specs main's two rows naming CHAIN_SOLANA_MISSING_LONG_TERM, Solana's
// -32009. Both give no class: they were written while the router declared none for it.
var missingLongTermRowIDs = []string{"solana.long_term_storage_slot_skipped", "solana.missing_in_long_term_storage"}

// This router declares CHAIN_SOLANA_MISSING_LONG_TERM a not-found row, C3 not_found (MAG-5279), and
// lava-specs main's two -32009 rows still give no class until the lava-specs change that gives them
// one lands after it. Booting on lava-specs main's real Solana spec keeps the section for SOLANA and
// for the chains that import it: no fallback, both rows reach the parser, and each resolves to the
// router's not-found verdict. Without common.RowClassesPendingInLavaSpecs the section fails §4.1 and
// is dropped whole, SOLANA on rule_violation and its importers on dependency_invalid.
func TestStaticSpecLoadKeepsSolanasSectionWhoseRowsPredateTheNotFoundClass(t *testing.T) {
	for _, chainID := range []string{"SOLANA", "SOLANAT", "SOLANAD"} {
		t.Run(chainID, func(t *testing.T) {
			inner, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
			require.NoError(t, err)
			parser := &recordingParser{ChainParser: inner}
			report, err := Load(context.Background(), parser, []string{lavaSpecsMainDir},
				routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}, "", "")
			require.NoError(t, err)
			require.Len(t, parser.set, 1)
			spec := parser.set[0]

			require.False(t, report.Policy.Fallback(), "the section is kept: reason %q, findings %v", report.Policy.Reason, report.Policy.Findings)
			require.False(t, spec.Errors.Refused())

			policy := common.NewChainErrorPolicy(chainID, spec.Errors, false)
			require.NotNil(t, policy)
			var ids []string
			for _, row := range spec.Errors.Rows {
				if row.Error != common.RouterErrorChainSolanaMissingLongTerm.Name {
					continue
				}
				ids = append(ids, row.ID)
				require.Empty(t, row.Class, "lava-specs main's row %s gives no class", row.ID)
				verdict := policy.VerdictOf(row)
				require.Same(t, common.RouterErrorChainSolanaMissingLongTerm, verdict, "a row naming a registered verdict resolves to the router's own")
				require.True(t, common.IsNotFoundRow(verdict), "row %s is read as a not-found row", row.ID)
			}
			require.ElementsMatch(t, missingLongTermRowIDs, ids)
		})
	}
}

// The allowance is the class-less row and nothing else: a row giving CHAIN_SOLANA_MISSING_LONG_TERM a
// class other than the registered one still fails §4.1, as does a class-less row naming another
// registered verdict that declares a class.
func TestStaticSpecLoadRowClassPendingAcceptsOnlyTheClassLessRow(t *testing.T) {
	const source = `"source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"`
	for _, tc := range []struct {
		name, row string
		fallback  bool
	}{
		{"no class: the row predates the router's", `{"id": "pol.a", "interface": "jsonrpc", "code": -32009, "error": "CHAIN_SOLANA_MISSING_LONG_TERM", ` + source + `}`, false},
		{"the registered class", `{"id": "pol.a", "interface": "jsonrpc", "code": -32009, "error": "CHAIN_SOLANA_MISSING_LONG_TERM", "class": "C3", "reason": "not_found", ` + source + `}`, false},
		{"another class", `{"id": "pol.a", "interface": "jsonrpc", "code": -32009, "error": "CHAIN_SOLANA_MISSING_LONG_TERM", "class": "C2", ` + source + `}`, true},
		{"another reason", `{"id": "pol.a", "interface": "jsonrpc", "code": -32009, "error": "CHAIN_SOLANA_MISSING_LONG_TERM", "class": "C3", "reason": "pruned", ` + source + `}`, true},
		{"a reason with no class", `{"id": "pol.a", "interface": "jsonrpc", "code": -32009, "error": "CHAIN_SOLANA_MISSING_LONG_TERM", "reason": "not_found", ` + source + `}`, true},
		{"another registered verdict with no class", `{"id": "pol.a", "interface": "jsonrpc", "code": -32007, "error": "CHAIN_SOLANA_LEDGER_JUMP", ` + source + `}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report, spec := loadPolicy(t, "POLPEND", policySpec("POLPEND", "", `{"schema_version": 1, "rows": [`+tc.row+`]}`))
			require.Equal(t, tc.fallback, report.Policy.Fallback(), "findings %v", report.Policy.Findings)
			require.Equal(t, tc.fallback, spec.Errors.Refused())
			if tc.fallback {
				require.Equal(t, specvalidate.ReasonRuleViolation, report.Policy.Reason)
			}
		})
	}
}

// excludedFromIndexRowID is lava-specs main's row naming CHAIN_SOLANA_EXCLUDED_FROM_INDEX, Solana's
// -32010. It gives C2, written while the router declared that.
const excludedFromIndexRowID = "solana.key_excluded_from_secondary_index"

// MAG-6298 declares Solana's -32010 a feature one node turned off, C3 method_off, and lava-specs
// main's row still gives C2 until the lava-specs change that follows the router. Booting on lava-specs
// main's real Solana spec keeps the section for SOLANA and for the chains that import it: no fallback,
// and the row resolves to the router's own verdict, which another provider is asked after. Without the
// entry in common.RowClassesPendingInLavaSpecs the row fails §4.1 and the section is dropped whole.
func TestStaticSpecLoadKeepsSolanasSectionWhoseIndexRowPredatesTheChange(t *testing.T) {
	for _, chainID := range []string{"SOLANA", "SOLANAT", "SOLANAD"} {
		t.Run(chainID, func(t *testing.T) {
			inner, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
			require.NoError(t, err)
			parser := &recordingParser{ChainParser: inner}
			report, err := Load(context.Background(), parser, []string{lavaSpecsMainDir},
				routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}, "", "")
			require.NoError(t, err)
			require.Len(t, parser.set, 1)
			spec := parser.set[0]

			require.False(t, report.Policy.Fallback(), "the section is kept: reason %q, findings %v", report.Policy.Reason, report.Policy.Findings)
			require.False(t, spec.Errors.Refused())

			policy := common.NewChainErrorPolicy(chainID, spec.Errors, false)
			require.NotNil(t, policy)
			found := false
			for _, row := range spec.Errors.Rows {
				if row.ID != excludedFromIndexRowID {
					continue
				}
				found = true
				require.Equal(t, spectypes.ErrorClassC2, row.Class, "lava-specs main's row still gives C2")
				verdict := policy.VerdictOf(row)
				require.Same(t, common.RouterErrorChainSolanaExcludedFromIndex, verdict, "a row naming a registered verdict resolves to the router's own")
				require.True(t, verdict.Retryable, "another provider is asked, whatever class the row gives")
			}
			require.True(t, found, "the row is in the section")
		})
	}
}

// The row may give the class it had or the registered one, and nothing else.
func TestStaticSpecLoadIndexRowPendingAcceptsTheOldClassAndTheNew(t *testing.T) {
	const source = `"source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"`
	for _, tc := range []struct {
		name, class string
		fallback    bool
	}{
		{"C2: the row predates the change", `"class": "C2", `, false},
		{"C3 method_off: the registered class", `"class": "C3", "reason": "method_off", `, false},
		{"C3 not_found", `"class": "C3", "reason": "not_found", `, true},
		{"no class", ``, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := `{"id": "pol.a", "interface": "jsonrpc", "code": -32010, "error": "CHAIN_SOLANA_EXCLUDED_FROM_INDEX", ` + tc.class + source + `}`
			report, spec := loadPolicy(t, "POLINDEX", policySpec("POLINDEX", "", `{"schema_version": 1, "rows": [`+row+`]}`))
			require.Equal(t, tc.fallback, report.Policy.Fallback(), "findings %v", report.Policy.Findings)
			require.Equal(t, tc.fallback, spec.Errors.Refused())
		})
	}
}

// pendingNotFoundRowIDs are lava-specs main's rows naming NEAR's UNKNOWN_BLOCK and UNKNOWN_CHUNK and
// Starknet's codes 24 and 29 (lava-specs 966e7f6, near.json and starknet.json, unchanged), by chain.
// Each gives C3 not_found, written while the router declared that.
var pendingNotFoundRowIDs = map[string]map[string]*common.RouterError{
	"NEAR": {"near.unknown_block": common.RouterErrorChainNEARUnknownBlock, "near.unknown_chunk": common.RouterErrorChainNEARUnknownChunk},
	"STRK": {"starknet.block_not_found": common.RouterErrorChainStarknetBlockNotFound, "starknet.txn_hash_not_found": common.RouterErrorChainStarknetTxHashNotFound},
}

// The R&D ruling of 12-09 (MAG-5279) makes NEAR's UNKNOWN_BLOCK and UNKNOWN_CHUNK pruned rows and
// Starknet's codes 24 and 29 behind rows, and lava-specs main's rows still give C3 not_found until the
// lava-specs change that follows the router. Booting on lava-specs main's real NEAR and Starknet
// specs keeps the section for each chain and for the chain that imports it: no fallback, and each row
// resolves to the router's own verdict, which is no longer a not-found row. Without the entries in
// common.RowClassesPendingInLavaSpecs the four rows fail §4.1 and the sections are dropped whole.
func TestStaticSpecLoadKeepsNEARAndStarknetSectionsWhoseRowsPredateTheRuling(t *testing.T) {
	for chainID, owner := range map[string]string{"NEAR": "NEAR", "NEART": "NEAR", "STRK": "STRK", "STRKS": "STRK"} {
		t.Run(chainID, func(t *testing.T) {
			inner, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
			require.NoError(t, err)
			parser := &recordingParser{ChainParser: inner}
			report, err := Load(context.Background(), parser, []string{lavaSpecsMainDir},
				routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}, "", "")
			require.NoError(t, err)
			require.Len(t, parser.set, 1)
			spec := parser.set[0]

			require.False(t, report.Policy.Fallback(), "the section is kept: reason %q, findings %v", report.Policy.Reason, report.Policy.Findings)
			require.False(t, spec.Errors.Refused())

			policy := common.NewChainErrorPolicy(chainID, spec.Errors, false)
			require.NotNil(t, policy)
			seen := map[string]bool{}
			for _, row := range spec.Errors.Rows {
				want, pending := pendingNotFoundRowIDs[owner][row.ID]
				if !pending {
					continue
				}
				seen[row.ID] = true
				require.Equal(t, spectypes.ErrorClassC3, row.Class, "lava-specs main's row %s", row.ID)
				require.Equal(t, spectypes.ErrorReasonNotFound, row.Reason, "lava-specs main's row %s still gives not_found", row.ID)
				verdict := policy.VerdictOf(row)
				require.Same(t, want, verdict, "a row naming a registered verdict resolves to the router's own")
				require.False(t, common.IsNotFoundRow(verdict), "row %s is no longer read as a not-found row", row.ID)
			}
			require.Len(t, seen, len(pendingNotFoundRowIDs[owner]), "every pending row is in the section: %v", seen)
		})
	}
}

// bitcoinOtherMinus5RowID is lava-specs main's row naming CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY,
// bitcoind's other -5 (lava-specs 966e7f6, btc.json, unchanged). It gives C3 not_found, written while
// the router declared that.
const bitcoinOtherMinus5RowID = "bitcoin.invalid_address_or_key"

// MAG-5279 keeps bitcoind's other -5 failing over, C3 pruned and not a not-found row, until the
// product question on it is answered, and lava-specs main's row still gives C3 not_found until the
// lava-specs change that follows the router. Booting on lava-specs main's real BTC spec keeps the
// section for BTC and for the three chains that import it: no fallback, and the row resolves to the
// router's own verdict, which is not a not-found row. Without the entry in
// common.RowClassesPendingInLavaSpecs the row fails §4.1, BTC falls back on rule_violation and its
// importers on dependency_invalid.
func TestStaticSpecLoadKeepsBitcoinSectionWhoseOtherMinus5RowPredatesTheChange(t *testing.T) {
	for _, chainID := range []string{"BTC", "BTCT", "BTCT4", "BTCS"} {
		t.Run(chainID, func(t *testing.T) {
			inner, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
			require.NoError(t, err)
			parser := &recordingParser{ChainParser: inner}
			report, err := Load(context.Background(), parser, []string{lavaSpecsMainDir},
				routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}, "", "")
			require.NoError(t, err)
			require.Len(t, parser.set, 1)
			spec := parser.set[0]

			require.False(t, report.Policy.Fallback(), "the section is kept: reason %q, findings %v", report.Policy.Reason, report.Policy.Findings)
			require.False(t, spec.Errors.Refused())

			policy := common.NewChainErrorPolicy(chainID, spec.Errors, false)
			require.NotNil(t, policy)
			found := false
			for _, row := range spec.Errors.Rows {
				if row.ID != bitcoinOtherMinus5RowID {
					continue
				}
				found = true
				require.Equal(t, spectypes.ErrorClassC3, row.Class)
				require.Equal(t, spectypes.ErrorReasonNotFound, row.Reason, "lava-specs main's row still gives not_found")
				verdict := policy.VerdictOf(row)
				require.Same(t, common.RouterErrorChainBitcoinInvalidAddressOrKey, verdict, "a row naming a registered verdict resolves to the router's own")
				require.False(t, common.IsNotFoundRow(verdict), "bitcoind's other -5 is not read as a not-found row")
			}
			require.True(t, found, "the row is in the section")
		})
	}
}
