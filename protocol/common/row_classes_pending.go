package common

import spectypes "github.com/magma-Devs/smart-router/types/spec"

// RowClassPending is what lava-specs main's rows naming a registered verdict still give, while the
// router declares the verdict another class or reason, and the lava-specs change that gives the rows
// the registered one.
type RowClassPending struct {
	// Class and Reason are what those rows give: both empty for rows written before the verdict
	// declared a class.
	Class, Reason string
	// Change is the lava-specs change that gives the rows the registered class, and what else goes
	// with the entry.
	Change string
}

// RowClassesPendingInLavaSpecs are registered verdicts whose class or reason this router changed
// before lava-specs main's rows naming them follow. A class change on a registered verdict lands on
// two sides: the registry here, and the rows that name it in lava-specs. The validator (specvalidate,
// PRD §4.1) wants a row naming a verdict that declares a class to give exactly that class and reason,
// so the rows written before the change would fail it, and the boot would drop the section of the
// chain and of every chain importing it (PRD §5.6). A row naming one of these that gives what the
// entry says lava-specs main's rows give is accepted instead: a row naming a registered verdict
// resolves to the router's own definition (ChainErrorPolicy.VerdictOf), so the row's class is never
// read, and the registered class acts either way. Any other row must give the registered class and
// reason.
//
// Keyed by the verdict's name, not its variable: router code that names a chain's own verdict makes
// it router-owned (TestFamilyOnlyVerdictsDeclareTheirClass), and this list changes nothing it does.
// An entry goes once lava-specs main's rows give the registered class:
// TestLavaSpecRowsMatchTheRouterFamilies, in the lava-specs chain families workflow, fails while an
// entry has no row left in lava-specs main giving what it says, and its message quotes the entry's
// Change. The list may be empty: its tests do not need an entry.
//
// The lava-specs change cannot merge on a router release alone. lava-specs CI checks a spec change
// against the newest router release and also the oldest at or above compatibility.json's min_router
// (v1.8.0), which carries no entry and rejects the new class (lava-specs #257's v1.8.0 errors
// validator and boot matrix legs, run 48038947906, 4.1/class). Avi's ruling of 12-09 (lava-specs #258,
// issuecomment-7550893389) keeps min_router at v1.8.0 and has the change declare v1.8.0's drops in
// lava-specs' .github/ci/bootmatrix/declared.json. The boot matrix leg already accepts them (lava-specs
// #257's v1.8.0 boot leg passes with its declarations); the errors validator leg does not yet accept a
// v1.8.0 4.1/class or 4.1/reason finding (lava-specs #268 turns only 4.4/source into a note), and that
// CI change is owed in lava-specs. So an entry's exit is: a router release that carries the entry, that
// CI change, then the lava-specs change with its v1.8.0 declarations; then the entry goes.
//
// The lava-specs change must also take these rows out of lava-specs' own CI fixtures
// (.claude/skills/create-spec/scripts/fixtures/errors_ci/near.json gives NEAR's two rows not_found;
// lava-specs #257 removes them): selftest_boot_matrix.sh boots the fixture with v1.8.0 and with the
// newest router, so a fixture row at either reason drops its chain on one of them once an entry goes.
// The staleness check above globs lava-specs' top-level spec files only, so it does not see a fixture;
// widening it would read fixtures written to be wrong.
var RowClassesPendingInLavaSpecs = map[string]RowClassPending{
	// MAG-5279: -32009 is a not-found row from this router version. lava-specs #257 gives Solana's two
	// rows C3 not_found; it merges after a router release carries this change, with its v1.8.0 drop
	// declared (see the exit above).
	"CHAIN_SOLANA_MISSING_LONG_TERM": {Change: "MAG-5279 declares it C3 not_found and lava-specs #257 gives Solana's two -32009 rows the class; " +
		"with the entry, delete protocol/staticspec/row_class_pending_boot_test.go's two -32009 tests " +
		"(TestStaticSpecLoadKeepsSolanasSectionWhoseRowsPredateTheNotFoundClass, TestStaticSpecLoadRowClassPendingAcceptsOnlyTheClassLessRow). " +
		"protocol/staticspec/testdata/lava-specs-main/solana.json holds Solana's rows from before either lava-specs change and goes with the last Solana entry: " +
		"while CHAIN_SOLANA_EXCLUDED_FROM_INDEX's entry stays, its boot test reads that file and needs every row in it to pass, " +
		"so refresh the file from lava-specs main instead and name the new commit in lavaSpecsMainDir's comment"},
	// MAG-6298: -32010 is a feature one node turned off, so another provider is asked. lava-specs main's
	// row still gives C2, the caller's own mistake, until a lava-specs change gives it C3 method_off,
	// after the router.
	"CHAIN_SOLANA_EXCLUDED_FROM_INDEX": {
		Class: spectypes.ErrorClassC2,
		Change: "MAG-6298 declares it C3 method_off, so another provider is asked, and a lava-specs change gives solana.key_excluded_from_secondary_index that class and reason; " +
			"with the entry, delete protocol/staticspec/row_class_pending_boot_test.go's two tests of that row " +
			"(TestStaticSpecLoadKeepsSolanasSectionWhoseIndexRowPredatesTheChange, TestStaticSpecLoadIndexRowPendingAcceptsTheOldClassAndTheNew). " +
			"protocol/staticspec/testdata/lava-specs-main/solana.json holds Solana's rows from before either lava-specs change and goes with the last Solana entry: " +
			"while CHAIN_SOLANA_MISSING_LONG_TERM's entry stays, its boot test reads that file and needs every row in it to pass, " +
			"so refresh the file from lava-specs main instead and name the new commit in lavaSpecsMainDir's comment",
	},
	// MAG-5279, R&D ruling 12-09: NEAR's UNKNOWN_BLOCK and UNKNOWN_CHUNK are pruned rows, and
	// Starknet's codes 24 and 29 behind rows, not not-found rows. lava-specs main's rows still give
	// not_found until a lava-specs change gives them the new reason, after the router.
	"CHAIN_NEAR_UNKNOWN_BLOCK":         nearAndStarknetRowsPending,
	"CHAIN_NEAR_UNKNOWN_CHUNK":         nearAndStarknetRowsPending,
	"CHAIN_STARKNET_BLOCK_NOT_FOUND":   nearAndStarknetRowsPending,
	"CHAIN_STARKNET_TX_HASH_NOT_FOUND": nearAndStarknetRowsPending,
	// MAG-5279: bitcoind's other -5 keeps failing over until the product question on it is answered,
	// so it is C3 pruned and not a not-found row. lava-specs main's bitcoin.invalid_address_or_key row
	// still gives not_found until the same lava-specs change moves it, after the router.
	"CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY": {
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound,
		Change: "MAG-5279 declares bitcoind's other -5 (CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY) C3 pruned, so it keeps failing over, " +
			"and a lava-specs change gives bitcoin.invalid_address_or_key that reason; " +
			"with the entry, delete protocol/staticspec/row_class_pending_boot_test.go's Bitcoin test and " +
			"protocol/staticspec/testdata/lava-specs-main/btc.json, which boot that row from before the change",
	},
}

// nearAndStarknetRowsPending is the entry of NEAR's two rows and Starknet's two, moved from not_found
// together.
var nearAndStarknetRowsPending = RowClassPending{
	Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound,
	Change: "MAG-5279 (R&D ruling 12-09) declares NEAR's UNKNOWN_BLOCK and UNKNOWN_CHUNK C3 pruned and Starknet's codes 24 and 29 C3 behind, " +
		"and a lava-specs change gives near.unknown_block, near.unknown_chunk, starknet.block_not_found and starknet.txn_hash_not_found those reasons; " +
		"and lava-specs' CI fixture .claude/skills/create-spec/scripts/fixtures/errors_ci/near.json drops its two NEAR rows in the same change (lava-specs #257); " +
		"with the four entries, delete protocol/staticspec/row_class_pending_boot_test.go's NEAR and Starknet test and " +
		"protocol/staticspec/testdata/lava-specs-main/near.json and starknet.json, which boot those rows from before the change",
}
