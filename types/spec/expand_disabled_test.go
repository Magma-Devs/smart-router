package spec

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// MAG-4185: a disabled api has to survive expansion into every spec that imports it, however
// deep, or the router sees the method as undeclared and relays it instead of refusing it.

func expandForTest(t *testing.T, specs map[string]Spec, index string) Spec {
	t.Helper()
	spec := specs[index]
	_, err := DoExpandSpec(context.Background(), &spec, map[string]bool{index: true}, &map[string]bool{}, index,
		func(_ context.Context, idx string) (Spec, bool) {
			s, ok := specs[idx]
			return s, ok
		})
	require.NoError(t, err)
	return spec
}

func collectionWith(apis ...*Api) *ApiCollection {
	return &ApiCollection{
		Enabled:        true,
		CollectionData: CollectionData{ApiInterface: "jsonrpc", Type: "POST"},
		Apis:           apis,
	}
}

func apiByName(t *testing.T, spec Spec, name string) *Api {
	t.Helper()
	require.Len(t, spec.ApiCollections, 1)
	var found *Api
	for _, api := range spec.ApiCollections[0].Apis {
		if api.Name == name {
			require.Nil(t, found, "%s appears twice", name)
			found = api
		}
	}
	return found
}

func TestExpand_DisabledApiReachesGrandchild(t *testing.T) {
	specs := map[string]Spec{
		"BASE": {Index: "BASE", Enabled: true, ApiCollections: []*ApiCollection{collectionWith(
			&Api{Name: "send", Enabled: true, ComputeUnits: 10},
			&Api{Name: "read", Enabled: true, ComputeUnits: 10},
		)}},
		"MID": {Index: "MID", Enabled: true, Imports: []string{"BASE"}, ApiCollections: []*ApiCollection{collectionWith(
			&Api{Name: "send", Enabled: false},
		)}},
		"LEAF": {Index: "LEAF", Enabled: true, Imports: []string{"MID"}, ApiCollections: []*ApiCollection{collectionWith()}},
	}

	for _, index := range []string{"MID", "LEAF"} {
		spec := expandForTest(t, specs, index)
		send := apiByName(t, spec, "send")
		require.NotNil(t, send, "%s lost the disabled marker", index)
		require.False(t, send.Enabled, index)
		require.True(t, apiByName(t, spec, "read").Enabled, index)
	}
}

func TestExpand_EnabledDefinitionBeatsInheritedDisabled(t *testing.T) {
	specs := map[string]Spec{
		"OFF": {Index: "OFF", Enabled: true, ApiCollections: []*ApiCollection{collectionWith(&Api{Name: "m", Enabled: false})}},
		"ON":  {Index: "ON", Enabled: true, ApiCollections: []*ApiCollection{collectionWith(&Api{Name: "m", Enabled: true, ComputeUnits: 5})}},
		// The importing spec re-enables it itself.
		"OWN": {Index: "OWN", Enabled: true, Imports: []string{"OFF"}, ApiCollections: []*ApiCollection{collectionWith(
			&Api{Name: "m", Enabled: true, ComputeUnits: 7},
		)}},
		// Two parents disagree, in both import orders: the enabled one is served.
		"OFF_ON": {Index: "OFF_ON", Enabled: true, Imports: []string{"OFF", "ON"}, ApiCollections: []*ApiCollection{collectionWith()}},
		"ON_OFF": {Index: "ON_OFF", Enabled: true, Imports: []string{"ON", "OFF"}, ApiCollections: []*ApiCollection{collectionWith()}},
	}

	own := apiByName(t, expandForTest(t, specs, "OWN"), "m")
	require.True(t, own.Enabled)
	require.Equal(t, uint64(7), own.ComputeUnits)

	for _, index := range []string{"OFF_ON", "ON_OFF"} {
		m := apiByName(t, expandForTest(t, specs, index), "m")
		require.NotNil(t, m, index)
		require.True(t, m.Enabled, index)
		require.Equal(t, uint64(5), m.ComputeUnits, index)
	}
}

// MAG-5931: a collection an import disables has to reach the importing spec too, still disabled, or
// the router sees its methods as undeclared and relays them instead of refusing them.

func addonCollection(addon string, enabled bool, apis ...*Api) *ApiCollection {
	collection := collectionWith(apis...)
	collection.Enabled = enabled
	collection.CollectionData.AddOn = addon
	return collection
}

func collectionsFor(spec Spec, addon string) []*ApiCollection {
	var found []*ApiCollection
	for _, collection := range spec.ApiCollections {
		if collection.CollectionData.AddOn == addon {
			found = append(found, collection)
		}
	}
	return found
}

func apiNames(collection *ApiCollection) []string {
	names := make([]string, 0, len(collection.Apis))
	for _, api := range collection.Apis {
		names = append(names, api.Name)
	}
	return names
}

// TEMPO's shape one level further down: MID disables a collection it inherits, and every spec that
// imports MID, however deep, gets that collection disabled, holding its apis and nothing else.
func TestExpand_DisabledCollectionReachesImporters(t *testing.T) {
	catalog := func() map[string]Spec {
		bundler := addonCollection("bundler", true, &Api{Name: "m1", Enabled: true}, &Api{Name: "m2", Enabled: true})
		bundler.ParseDirectives = []*ParseDirective{{FunctionTag: FUNCTION_TAG_GET_BLOCKNUM, ApiName: "m1"}}
		bundler.Verifications = []*Verification{{Name: "bundler", ParseDirective: &ParseDirective{FunctionTag: FUNCTION_TAG_VERIFICATION, ApiName: "m1"}}}
		bundler.Headers = []*Header{{Name: "x-bundler", Kind: Header_pass_send}}
		bundler.Extensions = []*Extension{{Name: "archive"}}
		return map[string]Spec{
			"BASE": {Index: "BASE", Enabled: true, ApiCollections: []*ApiCollection{collectionWith(&Api{Name: "read", Enabled: true}), bundler}},
			"MID":  {Index: "MID", Enabled: true, Imports: []string{"BASE"}, ApiCollections: []*ApiCollection{addonCollection("bundler", false)}},
			"LEAF": {Index: "LEAF", Enabled: true, Imports: []string{"MID"}, ApiCollections: []*ApiCollection{collectionWith()}},
			"DEEP": {Index: "DEEP", Enabled: true, Imports: []string{"LEAF"}, ApiCollections: []*ApiCollection{collectionWith()}},
		}
	}
	for _, index := range []string{"LEAF", "DEEP"} {
		bundler := collectionsFor(expandForTest(t, catalog(), index), "bundler")
		require.Len(t, bundler, 1, index)
		require.False(t, bundler[0].Enabled, index)
		require.Equal(t, []string{"m1", "m2"}, apiNames(bundler[0]), index)
		require.Empty(t, bundler[0].ParseDirectives, index)
		require.Empty(t, bundler[0].Verifications, index)
		require.Empty(t, bundler[0].Headers, index)
		require.Empty(t, bundler[0].Extensions, index)
	}
}

// The importing spec's own collection decides. Enabled, it is served as declared and takes none of
// the disabled import's apis. Disabled, it also takes the import's apis that it does not name, since
// expansion fills it from enabled imports only.
func TestExpand_ImporterOwnCollectionDecides(t *testing.T) {
	catalog := func(own *ApiCollection) map[string]Spec {
		return map[string]Spec{
			"OFF": {Index: "OFF", Enabled: true, ApiCollections: []*ApiCollection{
				collectionWith(), addonCollection("bundler", false, &Api{Name: "m1", Enabled: true}, &Api{Name: "m2", Enabled: true}),
			}},
			"CHILD": {Index: "CHILD", Enabled: true, Imports: []string{"OFF"}, ApiCollections: []*ApiCollection{collectionWith(), own}},
		}
	}

	reenabled := collectionsFor(expandForTest(t, catalog(addonCollection("bundler", true, &Api{Name: "m1", Enabled: true, ComputeUnits: 7})), "CHILD"), "bundler")
	require.Len(t, reenabled, 1)
	require.True(t, reenabled[0].Enabled)
	require.Equal(t, []string{"m1"}, apiNames(reenabled[0]))

	ownOff := collectionsFor(expandForTest(t, catalog(addonCollection("bundler", false, &Api{Name: "m1", Enabled: true, ComputeUnits: 7})), "CHILD"), "bundler")
	require.Len(t, ownOff, 1)
	require.False(t, ownOff[0].Enabled)
	require.Equal(t, []string{"m1", "m2"}, apiNames(ownOff[0]))
	require.Equal(t, uint64(7), ownOff[0].Apis[0].ComputeUnits, "the spec's own definition stays")
}

// Two imports disagree about a collection the importing spec does not declare: the enabled one is
// combined in as before, in either import order, and the disabled one adds nothing to it.
func TestExpand_EnabledImportCollectionBeatsDisabled(t *testing.T) {
	catalog := func() map[string]Spec {
		return map[string]Spec{
			"OFF":    {Index: "OFF", Enabled: true, ApiCollections: []*ApiCollection{addonCollection("bundler", false, &Api{Name: "off_only", Enabled: true})}},
			"ON":     {Index: "ON", Enabled: true, ApiCollections: []*ApiCollection{addonCollection("bundler", true, &Api{Name: "m", Enabled: true, ComputeUnits: 5})}},
			"OFF_ON": {Index: "OFF_ON", Enabled: true, Imports: []string{"OFF", "ON"}, ApiCollections: []*ApiCollection{collectionWith()}},
			"ON_OFF": {Index: "ON_OFF", Enabled: true, Imports: []string{"ON", "OFF"}, ApiCollections: []*ApiCollection{collectionWith()}},
		}
	}
	for _, index := range []string{"OFF_ON", "ON_OFF"} {
		bundler := collectionsFor(expandForTest(t, catalog(), index), "bundler")
		require.Len(t, bundler, 1, index)
		require.True(t, bundler[0].Enabled, index)
		require.Equal(t, []string{"m"}, apiNames(bundler[0]), index)
	}
}

// STRK's shape: an enabled collection inherits the spec's own disabled template through
// inheritance_apis. The apis a disabled import adds to that template arrive after the spec's own
// collections are expanded, so the template refuses them and the enabled collection never serves them.
func TestExpand_DisabledImportApisSkipInheritanceApis(t *testing.T) {
	template := func(apis ...*Api) *ApiCollection {
		collection := collectionWith(apis...)
		collection.Enabled = false
		collection.CollectionData.InternalPath = "HTTP-ONLY"
		return collection
	}
	served := collectionWith()
	served.CollectionData.InternalPath = "/rpc"
	served.InheritanceApis = []*CollectionData{{ApiInterface: "jsonrpc", Type: "POST", InternalPath: "HTTP-ONLY"}}
	specs := map[string]Spec{
		"PARENT": {Index: "PARENT", Enabled: true, ApiCollections: []*ApiCollection{template(&Api{Name: "m", Enabled: true}, &Api{Name: "extra", Enabled: true})}},
		"CHILD":  {Index: "CHILD", Enabled: true, Imports: []string{"PARENT"}, ApiCollections: []*ApiCollection{template(&Api{Name: "m", Enabled: true}), served}},
	}
	spec := expandForTest(t, specs, "CHILD")
	require.Len(t, spec.ApiCollections, 2)
	for _, collection := range spec.ApiCollections {
		switch collection.CollectionData.InternalPath {
		case "/rpc":
			require.True(t, collection.Enabled)
			require.Equal(t, []string{"m"}, apiNames(collection), "the enabled inheritor does not serve the import's extra api")
		case "HTTP-ONLY":
			require.False(t, collection.Enabled)
			require.Equal(t, []string{"m", "extra"}, apiNames(collection))
		default:
			t.Fatalf("unexpected collection %+v", collection.CollectionData)
		}
	}
}

// Carrying disabled collections writes nothing the catalog holds: the same spec expands the same way
// twice from one catalog, and the catalog's entry keeps its own collections as they were.
func TestExpand_DisabledCollectionsLeaveTheCatalogAlone(t *testing.T) {
	specs := map[string]Spec{
		"OFF": {Index: "OFF", Enabled: true, ApiCollections: []*ApiCollection{
			collectionWith(), addonCollection("bundler", false, &Api{Name: "m1", Enabled: true}), addonCollection("trace", false, &Api{Name: "t1", Enabled: true}),
		}},
		"CHILD": {Index: "CHILD", Enabled: true, Imports: []string{"OFF"}, ApiCollections: []*ApiCollection{collectionWith(), addonCollection("trace", false)}},
	}
	first := expandForTest(t, specs, "CHILD")
	second := expandForTest(t, specs, "CHILD")
	require.Equal(t, first, second)
	require.Len(t, collectionsFor(first, "bundler"), 1)
	require.Equal(t, []string{"t1"}, apiNames(collectionsFor(first, "trace")[0]))
	require.Len(t, specs["CHILD"].ApiCollections, 2)
	require.Empty(t, specs["CHILD"].ApiCollections[1].Apis, "the catalog's own disabled collection is not filled in place")
}
