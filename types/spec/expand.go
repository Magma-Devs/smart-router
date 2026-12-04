package spec

import (
	"context"
	"fmt"
	"slices"
)

// GetSpecFunc is the callback signature used by DoExpandSpec to retrieve a
// parent spec by its chain index.  The context parameter is accepted for
// interface compatibility with callers that hold a Cosmos sdk.Context (which
// satisfies context.Context); it is not used internally.
type GetSpecFunc func(ctx context.Context, index string) (Spec, bool)

// DoExpandSpec recursively resolves all Imports for spec, merging the API
// collections of each imported parent into spec.  depends tracks the set of
// spec indices currently on the call stack to detect import cycles; inherit
// accumulates every transitively imported index.  details is a human-readable
// trace string that is extended with each recursive call and returned for
// diagnostic purposes.
//
// It merges the `errors` sections too (PRD §2.5, MergeErrorsSections): spec.Errors becomes the
// chain's effective section, a new value, so the section a catalog holds is never changed. A section
// the merge refuses is no expansion error: the chain's apis expand as before, and the boot check
// refuses its policy (specvalidate.Chain).
func DoExpandSpec(
	ctx context.Context,
	spec *Spec,
	depends map[string]bool,
	inherit *map[string]bool,
	details string,
	getSpecFn GetSpecFunc,
) (string, error) {
	if spec == nil {
		return "", fmt.Errorf("DoExpandSpec: spec is nil")
	}

	parentsCollections := map[CollectionData][]*ApiCollection{}
	// The collections the imports disable, kept apart so nothing below inherits from them. They
	// reach the spec only through inheritDisabledCollections, once its own collections are expanded.
	var disabledParentCollections []*ApiCollection
	var parentsErrors []ParentErrors

	if len(spec.Imports) != 0 {
		// Accumulate every imported index in the inherit set.
		for _, index := range spec.Imports {
			(*inherit)[index] = true
		}

		details += "->["

		var parents []Spec
		comma := ""

		for _, index := range spec.Imports {
			imported, found := getSpecFn(ctx, index)
			if !found {
				details += fmt.Sprintf("%s%s(unknown)", comma, index)
				return details, fmt.Errorf("imported spec unknown: %s", index)
			}

			details += fmt.Sprintf("%s%s", comma, index)

			if _, found := depends[index]; found {
				return details, fmt.Errorf("import loops not allowed for spec: %s", index)
			}

			depends[index] = true
			var err error
			details, err = DoExpandSpec(ctx, &imported, depends, inherit, details, getSpecFn)
			if err != nil {
				return details, err
			}
			delete(depends, index)

			parents = append(parents, imported)
			parentsErrors = append(parentsErrors, ParentErrors{Index: index, Section: imported.Errors})
			comma = ","
		}

		details += "]"

		for _, parent := range parents {
			for _, parentCollection := range parent.ApiCollections {
				if !parentCollection.Enabled {
					disabledParentCollections = append(disabledParentCollections, parentCollection)
					continue
				}
				key := parentCollection.CollectionData
				if parentsCollections[key] == nil {
					parentsCollections[key] = []*ApiCollection{}
				}
				parentsCollections[key] = append(parentsCollections[key], parentCollection)
			}
		}
	}

	myCollections := make(map[CollectionData]*ApiCollection, len(spec.ApiCollections))
	for _, collection := range spec.ApiCollections {
		myCollections[collection.CollectionData] = collection
	}

	for _, collection := range spec.ApiCollections {
		if err := collection.InheritAllFields(myCollections, parentsCollections[collection.CollectionData]); err != nil {
			return details, err
		}
		delete(parentsCollections, collection.CollectionData)
	}

	if err := spec.CombineCollections(parentsCollections); err != nil {
		return details, err
	}
	spec.ApiCollections = inheritDisabledCollections(spec.ApiCollections, disabledParentCollections)

	spec.Errors = MergeErrorsSections(spec.Index, spec.Errors, parentsErrors)
	return details, nil
}

// inheritDisabledCollections carries the collections the imports disable into the importing spec,
// still disabled and holding only their apis (MAG-5931). Before, expansion dropped them, so a method
// that only such a collection declares reached the importing spec as undeclared and the router
// relayed it as a Default- api, where the spec that disabled it refuses it. The parser stores a
// disabled collection's apis as disabled entries, under keys no enabled collection declares.
//
// The collection the spec already has for the same CollectionData decides: its own, or one an
// enabled parent collection gave it. An enabled one is served as before and takes none of these
// apis. A disabled one of its own takes the apis it does not name, as expansion fills it from
// enabled parents only. An absent one is added. Between imports, the first to name an api wins.
// Parse directives, headers, extensions and verifications stay behind: a disabled collection is
// never served, and a reader that misses the flag finds nothing to serve.
//
// It runs after the spec's own collections are expanded, so an enabled collection that inherits a
// disabled one of the same spec through inheritance_apis never sees these apis. Nothing the caller
// passed in is written: the catalog a spec expands from shares its slices and collections.
func inheritDisabledCollections(collections, disabledParents []*ApiCollection) []*ApiCollection {
	if len(disabledParents) == 0 {
		return collections
	}
	collections = slices.Clone(collections)
	index := make(map[CollectionData]int, len(collections))
	for i, collection := range collections {
		index[collection.CollectionData] = i
	}
	for _, parent := range disabledParents {
		i, ok := index[parent.CollectionData]
		if !ok {
			i = len(collections)
			index[parent.CollectionData] = i
			collections = append(collections, &ApiCollection{CollectionData: parent.CollectionData})
		} else if collections[i].Enabled {
			continue
		}
		disabled := *collections[i]
		disabled.Apis = appendUnnamedApis(disabled.Apis, parent.Apis)
		collections[i] = &disabled
	}
	return collections
}

// appendUnnamedApis returns apis followed by the apis of more whose names it does not hold yet,
// in a new slice whenever it adds one.
func appendUnnamedApis(apis, more []*Api) []*Api {
	named := make(map[string]struct{}, len(apis)+len(more))
	for _, api := range apis {
		if api != nil {
			named[api.Name] = struct{}{}
		}
	}
	apis = slices.Clip(apis)
	for _, api := range more {
		if api == nil {
			continue
		}
		if _, ok := named[api.Name]; ok {
			continue
		}
		named[api.Name] = struct{}{}
		apis = append(apis, api)
	}
	return apis
}
