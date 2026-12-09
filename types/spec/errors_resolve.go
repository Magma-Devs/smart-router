package spec

import (
	"encoding/json"
	"fmt"
	"sort"
)

// Inheritance of the `errors` section (PRD PER-CHAIN-ERROR-CLASSIFICATION §2.5; MAG-5606): a chain's
// effective section is its own rows and shapes merged with its imports' effective sections.
// DoExpandSpec merges it as it merges the api collections, and ResolveErrors gives the same result
// from a catalog of unexpanded specs, for the validator, which never expands. Both call
// MergeErrorsSections, so the router and the validator can't resolve a chain differently.
//
// A section the merge can't resolve is not an expansion error: the chain's api definitions expand and
// load as before, and its policy is refused at boot (specvalidate.Chain, PRD §5.6), so it runs on the
// router's own rules. The effective section says why (GraphErrors, FailedImport); Usable is false.

// The kinds of graph error PRD §2.5 lists.
const (
	// GraphErrorDuplicateID is a spec listing two rows, or two shapes, with one id.
	GraphErrorDuplicateID = "duplicate_id"
	// GraphErrorDisablesNothing is a disabling entry naming no id the spec inherits.
	GraphErrorDisablesNothing = "disables_nothing"
	// GraphErrorConflict is an id two imports define differently, which the spec neither replaces
	// nor disables.
	GraphErrorConflict = "conflict"
	// GraphErrorTwoClasses is one verdict name with two classes or reasons in the effective rows.
	GraphErrorTwoClasses = "two_classes"
	// GraphErrorCycle is an import cycle (ResolveErrors; DoExpandSpec refuses one before it merges).
	GraphErrorCycle = "cycle"
)

// ErrorsGraphError is one thing the merge of a spec's section with its imports' refuses (PRD §2.5).
type ErrorsGraphError struct {
	// Spec is the spec whose merge found it: the chain's own section and its imports' together.
	Spec string
	// Item is the row's or shape's id, or the verdict name for GraphErrorTwoClasses.
	Item string
	// Kind is one of the GraphError* constants.
	Kind   string
	Detail string
}

func (e ErrorsGraphError) String() string { return e.Spec + ": " + e.Detail }

// ParentErrors is one import of a spec with its effective section, in the spec's import order.
type ParentErrors struct {
	Index   string
	Section *ErrorsSection
}

// MergeErrorsSections is the effective section of spec index (PRD §2.5), own being its section as the
// file wrote it and parents its imports' effective sections in import order:
//
//   - Rows: the spec's new rows (ids no import has) in file order, then each import's rows in import
//     order, a row the spec replaces by id in the import row's place and one it disables dropped. A
//     diamond yields one copy, at its first occurrence. "inherit": false keeps the spec's own rows
//     only; the imports' ids still count for the disabling check.
//   - Shapes the same way, whatever "inherit" says: an opted-out chain still reads its replies as its
//     imports do (§2.1).
//   - plain_text: the spec's methods, then each import's new ones. A list any of them writes, an
//     empty one included, stays a list (DeclaresPlainText): the opt-in is inherited, as the methods
//     are, whatever "inherit" says (§2.1, revision 15): a child that opts out of its imports' rows
//     still reads its replies as they do (MAG-5254).
//   - write_rows: the spec's own; never inherited (§2.1).
//
// It is nil when neither the spec nor any import has a section: the chain has no rows to lose. A
// section the router can't read (Readable false), the refused one included, is returned as it is: it
// takes nothing from its imports. A spec whose import's section can't be a policy (Usable false) gets
// a section that names that import (FailedImport) and holds nothing. One that is already effective
// is returned as it is: an effective section has dropped the disabled rows, so a second merge would
// bring them back.
func MergeErrorsSections(index string, own *ErrorsSection, parents []ParentErrors) *ErrorsSection {
	if own != nil && (own.effective || !own.Readable()) {
		return own
	}
	anySection := own != nil
	for _, parent := range parents {
		if parent.Section == nil {
			continue
		}
		anySection = true
		if !parent.Section.Usable() {
			return &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, effective: true, failedImport: parent.Index}
		}
	}
	if !anySection {
		return nil
	}

	merged := &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, effective: true}
	var ownRows []*ErrorRow
	var ownShapes []*ErrorShape
	if own != nil {
		ownRows, ownShapes = own.Rows, own.Shapes
		merged.WriteRows = append([]string(nil), own.WriteRows...)
		merged.PlainText = declaredPlainText(nil, own.PlainText)
		if own.Inherit != nil {
			inherit := *own.Inherit
			merged.Inherit = &inherit
		}
	}
	// What the chain takes from its imports is own.TakesFromParents' answer for each part, nil own
	// included, never a rule of the merge's own.
	parentRows := make([][]*ErrorRow, 0, len(parents))
	parentShapes := make([][]*ErrorShape, 0, len(parents))
	for _, parent := range parents {
		if parent.Section == nil {
			continue
		}
		// The imports' rows and shapes go to mergeByID whatever is taken: their ids still count for
		// the disabling and conflict checks.
		parentRows = append(parentRows, parent.Section.Rows)
		parentShapes = append(parentShapes, parent.Section.Shapes)
		if own.TakesFromParents(ErrorsPartPlainText) {
			merged.PlainText = declaredPlainText(merged.PlainText, parent.Section.PlainText)
			for _, method := range parent.Section.PlainText {
				if !containsString(merged.PlainText, method) {
					merged.PlainText = append(merged.PlainText, method)
				}
			}
		}
		if own.TakesFromParents(ErrorsPartWriteRows) {
			for _, apiInterface := range parent.Section.WriteRows {
				if !containsString(merged.WriteRows, apiInterface) {
					merged.WriteRows = append(merged.WriteRows, apiInterface)
				}
			}
		}
	}

	rows, rowErrors := mergeByID(index, "row", ownRows, parentRows, own.TakesFromParents(ErrorsPartRows),
		func(row *ErrorRow) string { return row.ID }, func(row *ErrorRow) bool { return row.Disabled })
	shapes, shapeErrors := mergeByID(index, "shape", ownShapes, parentShapes, own.TakesFromParents(ErrorsPartShapes),
		func(shape *ErrorShape) string { return shape.ID }, func(shape *ErrorShape) bool { return shape.Disabled })
	merged.Rows, merged.Shapes = rows, shapes
	merged.graphErrors = append(append(rowErrors, shapeErrors...), twoClasses(index, merged.Rows)...)
	return merged
}

// declaredPlainText is merged, a plain_text list so far, as a list once a section declares one
// (declared not nil, an empty one included), so the merge keeps "declared but empty" apart from "not
// declared". It adds no method: the caller does.
func declaredPlainText(merged, declared []string) []string {
	if merged == nil && declared != nil {
		return append(make([]string, 0, len(declared)), declared...)
	}
	return merged
}

// mergeByID is PRD §2.5's merge for one list, rows or shapes, with the graph errors it finds: a
// duplicate local id, a disabling entry naming no inherited id, and an id two imports define
// differently that the spec neither replaces nor disables. keepParents false keeps the spec's own
// items only.
func mergeByID[T any](index, kind string, own []T, parents [][]T, keepParents bool, idOf func(T) string, disabledOf func(T) bool) ([]T, []ErrorsGraphError) {
	var graphErrors []ErrorsGraphError
	ownByID := map[string]T{}
	disabled := map[string]bool{}
	var ownLive []T
	for _, item := range own {
		if isNil(item) {
			continue
		}
		id := idOf(item)
		if _, dup := ownByID[id]; dup || disabled[id] {
			graphErrors = append(graphErrors, ErrorsGraphError{
				Spec: index, Item: id, Kind: GraphErrorDuplicateID,
				Detail: fmt.Sprintf("duplicate local %s id %s", kind, id),
			})
			continue
		}
		if disabledOf(item) {
			disabled[id] = true
			continue
		}
		ownByID[id] = item
		ownLive = append(ownLive, item)
	}
	inherited := map[string]T{}
	for _, list := range parents {
		for _, item := range list {
			if isNil(item) {
				continue
			}
			id := idOf(item)
			if first, ok := inherited[id]; ok {
				_, replaced := ownByID[id]
				if !replaced && !disabled[id] && !sameJSON(first, item) {
					graphErrors = append(graphErrors, ErrorsGraphError{
						Spec: index, Item: id, Kind: GraphErrorConflict,
						Detail: fmt.Sprintf("two parents define %s %s differently; replace or disable it", kind, id),
					})
				}
				continue
			}
			inherited[id] = item
		}
	}
	for id := range disabled {
		if _, ok := inherited[id]; !ok {
			graphErrors = append(graphErrors, ErrorsGraphError{
				Spec: index, Item: id, Kind: GraphErrorDisablesNothing,
				Detail: fmt.Sprintf("disables %s %s, which no parent gives", kind, id),
			})
		}
	}
	sort.Slice(graphErrors, func(i, j int) bool { return graphErrors[i].Detail < graphErrors[j].Detail })
	if !keepParents {
		return ownLive, graphErrors
	}
	var merged []T
	seen := map[string]bool{}
	for _, item := range ownLive {
		if _, isInherited := inherited[idOf(item)]; !isInherited {
			merged = append(merged, item)
			seen[idOf(item)] = true
		}
	}
	for _, list := range parents {
		for _, item := range list {
			if isNil(item) {
				continue
			}
			id := idOf(item)
			if seen[id] || disabled[id] {
				continue
			}
			seen[id] = true
			if replacement, ok := ownByID[id]; ok {
				item = replacement
			}
			merged = append(merged, item)
		}
	}
	return merged, graphErrors
}

// twoClasses is one verdict name given two classes or reasons in a chain's effective rows (PRD §2.5,
// §4.1): the router derives a verdict's flags from its class, so a name has one per chain. An answer
// row's not-found reads a null answer and keeps the C3 not_found the validator requires of it, so
// only error rows are compared.
func twoClasses(index string, rows []*ErrorRow) []ErrorsGraphError {
	var graphErrors []ErrorsGraphError
	classes := map[string]string{}
	for _, row := range rows {
		if row == nil || row.Error == "" || row.Answer {
			continue
		}
		class := row.Class + "/" + row.EffectiveReason()
		if seen, ok := classes[row.Error]; ok && seen != class {
			graphErrors = append(graphErrors, ErrorsGraphError{
				Spec: index, Item: row.Error, Kind: GraphErrorTwoClasses,
				Detail: fmt.Sprintf("%s has two classes in the chain's rows (%s and %s)", row.Error, seen, class),
			})
			continue
		}
		classes[row.Error] = class
	}
	return graphErrors
}

// ResolveErrors is chain index's effective section over catalog (PRD §2.5), as DoExpandSpec leaves
// it on the expanded spec, without expanding the api collections. An import catalog lacks counts as
// one with no section: the validator reports it (specvalidate, 4.1/imports), and expansion refuses
// it. A spec on an import cycle has the cycle as its own graph error, and a spec importing one takes
// it as a failed import.
func ResolveErrors(catalog map[string]Spec, index string) *ErrorsSection {
	return resolveErrors(catalog, index, map[string]*ErrorsSection{})
}

func resolveErrors(catalog map[string]Spec, index string, resolved map[string]*ErrorsSection) *ErrorsSection {
	if section, ok := resolved[index]; ok {
		return section
	}
	spec, ok := catalog[index]
	if !ok {
		return nil
	}
	if through, cyclic := importCycle(catalog, index); cyclic {
		section := &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, effective: true, graphErrors: []ErrorsGraphError{{
			Spec: index, Item: through, Kind: GraphErrorCycle,
			Detail: fmt.Sprintf("imports %s, which imports %s back: import loops are not allowed", through, index),
		}}}
		resolved[index] = section
		return section
	}
	parents := make([]ParentErrors, 0, len(spec.Imports))
	for _, parent := range spec.Imports {
		parents = append(parents, ParentErrors{Index: parent, Section: resolveErrors(catalog, parent, resolved)})
	}
	section := MergeErrorsSections(index, spec.Errors, parents)
	resolved[index] = section
	return section
}

// importCycle reports whether spec index imports itself, directly or through other imports, with the
// direct import the cycle goes through.
func importCycle(catalog map[string]Spec, index string) (string, bool) {
	for _, direct := range catalog[index].Imports {
		seen := map[string]bool{}
		stack := []string{direct}
		for len(stack) > 0 {
			current := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if current == index {
				return direct, true
			}
			if seen[current] {
				continue
			}
			seen[current] = true
			stack = append(stack, catalog[current].Imports...)
		}
	}
	return "", false
}

// Effective reports whether the section is a chain's effective one, merged with its imports'
// (MergeErrorsSections), rather than one a spec file wrote.
func (s *ErrorsSection) Effective() bool { return s != nil && s.effective }

// GraphErrors are what the merge that made this effective section refused (PRD §2.5), its own spec's
// merge only: an import's are behind FailedImport.
func (s *ErrorsSection) GraphErrors() []ErrorsGraphError {
	if s == nil {
		return nil
	}
	return s.graphErrors
}

// FailedImport is the import whose section can't be a policy, which takes this chain's with it (PRD
// §5.6, dependency_invalid); "" when there is none.
func (s *ErrorsSection) FailedImport() string {
	if s == nil {
		return ""
	}
	return s.failedImport
}

// Usable reports whether the section can be a chain's policy: the router reads it, its merge found no
// graph error, and no section it inherits from failed. A spec file's own section, never merged, is
// usable when readable; the validator's rules come on top (specvalidate.Chain).
func (s *ErrorsSection) Usable() bool {
	return s.Readable() && len(s.graphErrors) == 0 && s.failedImport == ""
}

func containsString(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}

// isNil reports whether item, a *ErrorRow or *ErrorShape, is a nil pointer: a `null` in a spec's list.
func isNil[T any](item T) bool {
	switch typed := any(item).(type) {
	case *ErrorRow:
		return typed == nil
	case *ErrorShape:
		return typed == nil
	}
	return false
}

func sameJSON(a, b any) bool {
	left, errLeft := json.Marshal(a)
	right, errRight := json.Marshal(b)
	return errLeft == nil && errRight == nil && string(left) == string(right)
}
