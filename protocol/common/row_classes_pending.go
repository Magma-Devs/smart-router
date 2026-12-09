package common

// RowClassesPendingInLavaSpecs are registered verdicts this router declares a class for before
// lava-specs main's rows naming them give it, each with the lava-specs change that gives it. A class
// change on a registered verdict lands on two sides: the registry here, and the rows that name it in
// lava-specs. The validator (specvalidate, PRD §4.1) wants a row naming a verdict that declares a
// class to give exactly that class, so the rows written before the declaration, which give none,
// would fail it, and the boot would drop the section of the chain and of every chain importing it
// (PRD §5.6). A row naming one of these with neither class nor reason is accepted instead: a row
// naming a registered verdict resolves to the router's own definition (ChainErrorPolicy.VerdictOf),
// so the row's class is never read, and the registered class acts either way. A row that gives a
// class or reason must still give the registered ones.
//
// Keyed by the verdict's name, not its variable: router code that names a chain's own verdict makes
// it router-owned (TestFamilyOnlyVerdictsDeclareTheirClass), and this list changes nothing it does.
// An entry goes once lava-specs main's rows give the class: TestLavaSpecRowsMatchTheRouterFamilies,
// in the lava-specs chain families workflow, fails while an entry has no class-less row left in
// lava-specs main to cover, and its message quotes the entry. Each entry names the change that gives
// the class and what else goes with it. The list may be empty: its tests do not need an entry.
var RowClassesPendingInLavaSpecs = map[string]string{
	// MAG-5279: -32009 is a not-found row from this router version. lava-specs #257 gives Solana's two
	// rows C3 not_found, and merges after the router: lava-specs CI validates against a router
	// release, which rejects a class on a verdict that declares none until it carries this change.
	"CHAIN_SOLANA_MISSING_LONG_TERM": "MAG-5279 declares it C3 not_found and lava-specs #257 gives Solana's two -32009 rows the class; " +
		"with the entry, delete protocol/staticspec/row_class_pending_boot_test.go and protocol/staticspec/testdata/lava-specs-main/solana.json, " +
		"which boot Solana's rows from before the class",
}
