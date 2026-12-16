package spec

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// resolveSpec is a spec with imports and a section built in code, serving jsonrpc.
func resolveSpec(index string, imports []string, section *ErrorsSection) Spec {
	return Spec{
		Index: index, Enabled: true, Imports: imports, Errors: section,
		ApiCollections: []*ApiCollection{{Enabled: true, CollectionData: CollectionData{ApiInterface: APIInterfaceJsonRPC}}},
	}
}

func resolveRow(id, errorName, class string) *ErrorRow {
	return &ErrorRow{ID: id, Interface: InterfaceList{APIInterfaceJsonRPC}, Code: json.RawMessage(`-32000`), Error: errorName, Class: class, Source: "s"}
}

func section(rows ...*ErrorRow) *ErrorsSection {
	return &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Rows: rows}
}

func rowKeys(s *ErrorsSection) []string {
	keys := make([]string, 0, len(s.Rows))
	for _, row := range s.Rows {
		keys = append(keys, fmt.Sprintf("%s:%s", row.ID, row.Class))
	}
	return keys
}

// expand is the chain's spec as the router expands it (DoExpandSpec, which merges the sections).
func expand(t *testing.T, catalog map[string]Spec, index string) Spec {
	t.Helper()
	spec := catalog[index]
	_, err := DoExpandSpec(context.Background(), &spec, map[string]bool{index: true}, &map[string]bool{}, index,
		func(_ context.Context, i string) (Spec, bool) { s, ok := catalog[i]; return s, ok })
	require.NoError(t, err)
	return spec
}

// PRD §8.3: a row a child replaces applies only to the child and keeps its parent row's place
// (ETH1 C5 vs BASE C2); the child's new rows come first, a disabled row is dropped, a diamond's rows
// come once, at their first occurrence.
func TestMergeErrorsSections_FollowsTheInheritanceOrder(t *testing.T) {
	catalog := map[string]Spec{
		"ETH1": resolveSpec("ETH1", nil, section(
			resolveRow("evm.first", "CHAIN_EVM_FIRST", ErrorClassC2),
			resolveRow("evm.lagging", "CHAIN_EVM_LAGGING", ErrorClassC5),
			resolveRow("evm.last", "CHAIN_EVM_LAST", ErrorClassC2),
		)),
		"L2":   resolveSpec("L2", []string{"ETH1"}, nil),
		"BASE": resolveSpec("BASE", []string{"ETH1", "L2"}, section(resolveRow("base.own", "CHAIN_EVM_BASE_OWN", ErrorClassC2), resolveRow("evm.lagging", "CHAIN_EVM_LAGGING", ErrorClassC2), &ErrorRow{ID: "evm.last", Disabled: true})),
	}
	base := ResolveErrors(catalog, "BASE")
	require.True(t, base.Usable(), "%v", base.GraphErrors())
	require.Equal(t, []string{"base.own:C2", "evm.first:C2", "evm.lagging:C2"}, rowKeys(base), "the child's new row first; the replacement in ETH1's place; the disabled row gone; ETH1's rows once though L2 brings them again")
	require.Equal(t, []string{"evm.first:C2", "evm.lagging:C5", "evm.last:C2"}, rowKeys(ResolveErrors(catalog, "ETH1")), "the parent keeps its own row")
	require.Equal(t, []string{"evm.first:C2", "evm.lagging:C5", "evm.last:C2"}, rowKeys(ResolveErrors(catalog, "L2")), "a spec without a section takes its imports'")
	require.Nil(t, catalog["BASE"].Errors.GraphErrors())
	require.False(t, catalog["BASE"].Errors.Effective(), "resolving never touches the catalog's section")
}

// "inherit": false drops the imports' rows only: their shapes and plain_text still apply, so a chain
// that opted out reads its replies as before (PRD §2.1). write_rows is never inherited.
func TestMergeErrorsSections_InheritFalseKeepsShapesAndPlainText(t *testing.T) {
	inherit := false
	parent := section(resolveRow("cosmossdk.a", "CHAIN_COSMOS_A", ErrorClassC2))
	parent.Shapes = []*ErrorShape{{ID: "cosmossdk.broadcast", Interface: APIInterfaceRest, Code: "/tx_response/code", Source: "s"}}
	parent.PlainText = []string{"GET /status"}
	parent.WriteRows = []string{APIInterfaceRest}
	child := &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inherit, PlainText: []string{"GET /health"}}
	catalog := map[string]Spec{"COSMOSSDK": resolveSpec("COSMOSSDK", nil, parent), "CANTO": resolveSpec("CANTO", []string{"COSMOSSDK"}, child)}

	canto := ResolveErrors(catalog, "CANTO")
	require.True(t, canto.Usable())
	require.Empty(t, canto.Rows)
	require.Len(t, canto.Shapes, 1)
	require.Equal(t, "cosmossdk.broadcast", canto.Shapes[0].ID)
	require.Equal(t, []string{"GET /health", "GET /status"}, canto.PlainText)
	require.Empty(t, canto.WriteRows, "write_rows is each chain's own")
	require.Equal(t, []string{APIInterfaceRest}, ResolveErrors(catalog, "COSMOSSDK").WriteRows)
}

// The expanded spec carries the same effective section the validator resolves from the catalog, and
// expansion leaves the catalog's sections as they were.
func TestDoExpandSpec_MergesTheErrorsSectionAsResolveErrorsDoes(t *testing.T) {
	catalog := map[string]Spec{
		"ROOT":  resolveSpec("ROOT", nil, section(resolveRow("x.a", "CHAIN_X_A", ErrorClassC2), resolveRow("x.b", "CHAIN_X_B", ErrorClassC2))),
		"MID":   resolveSpec("MID", []string{"ROOT"}, nil),
		"CHILD": resolveSpec("CHILD", []string{"MID"}, section(resolveRow("x.b", "CHAIN_X_B", ErrorClassC5), &ErrorRow{ID: "x.a", Disabled: true})),
		"BARE":  resolveSpec("BARE", nil, nil),
	}
	original := catalog["CHILD"].Errors
	expanded := expand(t, catalog, "CHILD")
	require.True(t, expanded.Errors.Effective())
	require.Equal(t, rowKeys(ResolveErrors(catalog, "CHILD")), rowKeys(expanded.Errors))
	require.Equal(t, []string{"x.b:C5"}, rowKeys(expanded.Errors))
	require.Same(t, original, catalog["CHILD"].Errors, "the catalog keeps the section its file wrote")
	require.Len(t, original.Rows, 2, "with its disabling entry")

	require.Nil(t, expand(t, catalog, "BARE").Errors, "no section anywhere stays none: no rows to lose")

	// A second merge of an effective section changes nothing: the disabled row stays gone.
	again := MergeErrorsSections("CHILD", expanded.Errors, []ParentErrors{{Index: "MID", Section: ResolveErrors(catalog, "MID")}})
	require.Same(t, expanded.Errors, again)
}

// PRD §2.5's graph errors: none fails the expansion, every one makes the section unusable, and an
// import's takes its dependants with it.
func TestMergeErrorsSections_ReportsTheGraphErrors(t *testing.T) {
	kinds := func(s *ErrorsSection) []string {
		var out []string
		for _, graphError := range s.GraphErrors() {
			out = append(out, graphError.Kind+" "+graphError.Item)
		}
		return out
	}
	catalog := map[string]Spec{
		"LEFT":  resolveSpec("LEFT", nil, section(resolveRow("x.shared", "CHAIN_X_ONE", ErrorClassC2))),
		"RIGHT": resolveSpec("RIGHT", nil, section(resolveRow("x.shared", "CHAIN_X_TWO", ErrorClassC2))),
		// A diamond that agrees is no conflict.
		"SAME":    resolveSpec("SAME", nil, section(resolveRow("x.shared", "CHAIN_X_ONE", ErrorClassC2))),
		"DIAMOND": resolveSpec("DIAMOND", []string{"LEFT", "SAME"}, nil),
		"CHILD":   resolveSpec("CHILD", []string{"LEFT", "RIGHT"}, section(&ErrorRow{ID: "x.nothing", Disabled: true})),
		"DUP":     resolveSpec("DUP", nil, section(resolveRow("x.a", "CHAIN_X_A", ErrorClassC2), resolveRow("x.a", "CHAIN_X_A", ErrorClassC2))),
		"CLASSES": resolveSpec("CLASSES", []string{"LEFT"}, section(resolveRow("x.mine", "CHAIN_X_ONE", ErrorClassC5))),
		"KID":     resolveSpec("KID", []string{"CHILD"}, section(resolveRow("kid.own", "CHAIN_X_KID", ErrorClassC2))),
		"FUTURE":  resolveSpec("FUTURE", nil, nil),
		"MIXED":   resolveSpec("MIXED", []string{"FUTURE"}, section(resolveRow("mixed.own", "CHAIN_X_MIXED", ErrorClassC2))),
		"LOOPA":   resolveSpec("LOOPA", []string{"LOOPB"}, section(resolveRow("loop.a", "CHAIN_X_LOOP", ErrorClassC2))),
		"LOOPB":   resolveSpec("LOOPB", []string{"LOOPA"}, nil),
	}
	future := catalog["FUTURE"]
	future.Errors = &ErrorsSection{}
	require.NoError(t, json.Unmarshal([]byte(`{"schema_version": 2, "rows": "version 2's"}`), future.Errors))
	catalog["FUTURE"] = future

	require.True(t, ResolveErrors(catalog, "DIAMOND").Usable())
	require.Len(t, ResolveErrors(catalog, "DIAMOND").Rows, 1)

	child := ResolveErrors(catalog, "CHILD")
	require.False(t, child.Usable())
	require.ElementsMatch(t, []string{GraphErrorConflict + " x.shared", GraphErrorDisablesNothing + " x.nothing"}, kinds(child))
	require.Equal(t, []string{GraphErrorDuplicateID + " x.a"}, kinds(ResolveErrors(catalog, "DUP")))
	require.Equal(t, []string{GraphErrorTwoClasses + " CHAIN_X_ONE"}, kinds(ResolveErrors(catalog, "CLASSES")))

	kid := ResolveErrors(catalog, "KID")
	require.False(t, kid.Usable())
	require.Equal(t, "CHILD", kid.FailedImport(), "an import's graph errors take its dependants with it")
	require.Empty(t, kid.Rows)
	require.Empty(t, kid.GraphErrors(), "the import's errors are the import's")

	mixed := ResolveErrors(catalog, "MIXED")
	require.Equal(t, "FUTURE", mixed.FailedImport(), "mixed schemas: a section of another version takes its importers with it")
	require.False(t, mixed.Usable())

	// Every spec on a cycle reports it as its own, so the validator finds it from either end.
	require.Equal(t, []string{GraphErrorCycle + " LOOPB"}, kinds(ResolveErrors(catalog, "LOOPA")))
	require.Equal(t, []string{GraphErrorCycle + " LOOPA"}, kinds(ResolveErrors(catalog, "LOOPB")))
	catalog["OUTSIDE"] = resolveSpec("OUTSIDE", []string{"LOOPA"}, nil)
	require.Equal(t, "LOOPA", ResolveErrors(catalog, "OUTSIDE").FailedImport())

	expanded := expand(t, catalog, "CHILD")
	require.False(t, expanded.Errors.Usable(), "expansion carries the graph errors, and still succeeds")
}

// "inherit": false opts out of the parents' rows only (PRD §2.1, §5.6, revision 15): the chain keeps
// their shapes and plain_text, so it is still their dependant, and a parent whose section can't be a
// policy takes it down with the rest, through expansion as through ResolveErrors.
func TestMergeErrorsSections_InheritFalseStillFallsWithAFailingParent(t *testing.T) {
	inherit := false
	optOut := func() *ErrorsSection { return &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inherit} }
	catalog := map[string]Spec{
		"DUP":      resolveSpec("DUP", nil, section(resolveRow("x.a", "CHAIN_X_A", ErrorClassC2), resolveRow("x.a", "CHAIN_X_A", ErrorClassC2))),
		"OPTOUT":   resolveSpec("OPTOUT", []string{"DUP"}, optOut()),
		"GOOD":     resolveSpec("GOOD", nil, section(resolveRow("x.b", "CHAIN_X_B", ErrorClassC2))),
		"OPTOUTOK": resolveSpec("OPTOUTOK", []string{"GOOD"}, optOut()),
	}
	require.False(t, ResolveErrors(catalog, "DUP").Usable())

	resolved := ResolveErrors(catalog, "OPTOUT")
	require.False(t, resolved.Usable(), "an opted-out chain falls with its parent")
	require.Equal(t, "DUP", resolved.FailedImport())
	expanded := expand(t, catalog, "OPTOUT")
	require.False(t, expanded.Errors.Usable())
	require.Equal(t, "DUP", expanded.Errors.FailedImport())

	ok := ResolveErrors(catalog, "OPTOUTOK")
	require.True(t, ok.Usable(), "while its parent passes, it stands")
	require.Empty(t, ok.Rows)
}

// A chain opts in to reading its REST reads' 2xx answers as JSON only by writing plain_text, an empty
// list included (DeclaresPlainText, MAG-5254). Decoding keeps "plain_text": [] apart from no key and
// from null, and the merge keeps it on the chain and on every chain that imports it, through
// ResolveErrors and DoExpandSpec alike.
func TestErrorsSection_DeclaresPlainText_SurvivesDecodingAndTheMerge(t *testing.T) {
	decode := func(t *testing.T, literal string) *ErrorsSection {
		t.Helper()
		var decoded ErrorsSection
		require.NoError(t, json.Unmarshal([]byte(literal), &decoded))
		return &decoded
	}
	empty := decode(t, `{"schema_version":1,"plain_text":[]}`)
	require.True(t, empty.DeclaresPlainText(), "an empty list is declared")
	require.NotNil(t, empty.PlainText)
	require.False(t, decode(t, `{"schema_version":1}`).DeclaresPlainText(), "no key")
	require.False(t, decode(t, `{"schema_version":1,"plain_text":null}`).DeclaresPlainText(), "null")
	require.False(t, decode(t, `{"schema_version":2,"plain_text":[]}`).DeclaresPlainText(), "a section of another version is dropped whole")
	require.False(t, RefusedErrorsSection().DeclaresPlainText())
	var none *ErrorsSection
	require.False(t, none.DeclaresPlainText())

	catalog := map[string]Spec{
		"OPTEDIN":  resolveSpec("OPTEDIN", nil, decode(t, `{"schema_version":1,"plain_text":[]}`)),
		"IMPORTER": resolveSpec("IMPORTER", []string{"OPTEDIN"}, nil),
		"OWNROWS":  resolveSpec("OWNROWS", []string{"OPTEDIN"}, section(resolveRow("own.row", "CHAIN_OWN_ROW", ErrorClassC2))),
		"SILENT":   resolveSpec("SILENT", nil, section(resolveRow("silent.row", "CHAIN_SILENT_ROW", ErrorClassC2))),
	}
	for _, chain := range []string{"OPTEDIN", "IMPORTER", "OWNROWS"} {
		resolved := ResolveErrors(catalog, chain)
		require.True(t, resolved.DeclaresPlainText(), "%s: resolved", chain)
		require.Empty(t, resolved.PlainText, "%s", chain)
		require.True(t, expand(t, catalog, chain).Errors.DeclaresPlainText(), "%s: expanded", chain)
	}
	require.False(t, ResolveErrors(catalog, "SILENT").DeclaresPlainText())
	require.False(t, expand(t, catalog, "SILENT").Errors.DeclaresPlainText())
}

// A child takes its imports' plain_text opt-in whatever "inherit" says (PRD §2.1, revision 15): a
// child with "inherit": false drops its imports' rows only, and still reads its replies as they do
// (MAG-5254). No child can undo the opt-in it takes. A chain whose imports declare nothing declares
// plain_text only when its own section does.
func TestErrorsSection_EveryImporterTakesTheImportsOptIn(t *testing.T) {
	inherit := false
	optedIn := &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, PlainText: []string{}}
	catalog := map[string]Spec{
		"OPTEDIN":   resolveSpec("OPTEDIN", nil, optedIn),
		"OPTEDOUT":  resolveSpec("OPTEDOUT", []string{"OPTEDIN"}, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inherit}),
		"OWNLIST":   resolveSpec("OWNLIST", []string{"OPTEDIN"}, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inherit, PlainText: []string{}}),
		"INHERITS":  resolveSpec("INHERITS", []string{"OPTEDIN"}, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion}),
		"NOSECTION": resolveSpec("NOSECTION", []string{"OPTEDIN"}, nil),
		"PLAIN":     resolveSpec("PLAIN", nil, section(resolveRow("plain.row", "CHAIN_PLAIN_ROW", ErrorClassC2))),
		"OPTSOWN":   resolveSpec("OPTSOWN", []string{"PLAIN"}, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inherit, PlainText: []string{}}),
		"PLAINKID":  resolveSpec("PLAINKID", []string{"PLAIN"}, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inherit}),
	}
	for chain, want := range map[string]bool{"OPTEDOUT": true, "OWNLIST": true, "INHERITS": true, "NOSECTION": true, "OPTSOWN": true, "PLAINKID": false} {
		require.Equal(t, want, ResolveErrors(catalog, chain).DeclaresPlainText(), "%s: resolved", chain)
		require.Equal(t, want, expand(t, catalog, chain).Errors.DeclaresPlainText(), "%s: expanded", chain)
	}
}
