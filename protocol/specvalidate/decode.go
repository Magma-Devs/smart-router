package specvalidate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// Loaded is one spec as the validator read it: decoded the way the router decodes it, and its
// `errors` section decoded strictly, so a key this router version doesn't know is a finding.
type Loaded struct {
	Spec spectypes.Spec
	File string
	// Strict is the strict decoding's finding, nil when the section is absent or decodes cleanly.
	Strict *Finding
}

// strictSection is ErrorsSection without its UnmarshalJSON. That method never fails, so a section
// the router can't read drops whole and its spec still loads (PRD §5.6), and a decoder hands it the
// bytes without DisallowUnknownFields; here an unknown key has to fail.
type strictSection spectypes.ErrorsSection

// DecodeSectionStrict decodes an `errors` section, refusing a key this router version doesn't know
// (PRD §4.1: "any value the router version doesn't know (schema mismatch)").
func DecodeSectionStrict(raw json.RawMessage) (*spectypes.ErrorsSection, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var section strictSection
	if err := decoder.Decode(&section); err != nil {
		return nil, err
	}
	// encoding/json matches a key to a field case-insensitively, so "Class" or "Rows" decodes as if
	// it were "class" or "rows" while the schema refuses it: hold the keys to the router's exact names.
	if err := exactKeys(raw, reflect.TypeOf(spectypes.ErrorsSection{}), "errors"); err != nil {
		return nil, err
	}
	decoded := spectypes.ErrorsSection(section)
	return &decoded, nil
}

// exactKeys reports a key of the JSON object raw that names one of typ's fields in another casing,
// recursing into the fields that hold objects or lists of them (rows, shapes, when).
func exactKeys(raw json.RawMessage, typ reflect.Type, where string) error {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil //nolint:nilerr // not an object: the strict decoder before this already reported what it is
	}
	fields := map[string]reflect.Type{}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if name, _, _ := strings.Cut(field.Tag.Get("json"), ","); name != "" && name != "-" {
			fields[name] = field.Type
		}
	}
	for key, value := range object {
		fieldType, exact := fields[key]
		if !exact {
			for name := range fields {
				if strings.EqualFold(name, key) {
					return fmt.Errorf("%s: key %q: the field is %q (keys are case-sensitive)", where, key, name)
				}
			}
			continue
		}
		for fieldType.Kind() == reflect.Pointer {
			fieldType = fieldType.Elem()
		}
		switch {
		case fieldType.Kind() == reflect.Struct:
			if err := exactKeys(value, fieldType, where+"."+key); err != nil {
				return err
			}
		case fieldType.Kind() == reflect.Slice && elemStruct(fieldType) != nil:
			var items []json.RawMessage
			if json.Unmarshal(value, &items) == nil {
				for i, item := range items {
					if err := exactKeys(item, elemStruct(fieldType), fmt.Sprintf("%s.%s[%d]", where, key, i)); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// elemStruct is the struct a slice's elements are or point to, nil when they are neither.
func elemStruct(slice reflect.Type) reflect.Type {
	elem := slice.Elem()
	for elem.Kind() == reflect.Pointer {
		elem = elem.Elem()
	}
	if elem.Kind() == reflect.Struct {
		return elem
	}
	return nil
}

// LoadPath reads every spec in path, a proposal file or a directory of them (its top-level *.json
// files), keyed by index; a later file wins for the same index, as the router's loader does. A file
// that can't be read or decoded is an error; LoadPathReporting reads past it.
func LoadPath(path string) (map[string]Loaded, error) {
	loaded, failed, err := LoadPathReporting(path)
	if err != nil {
		return nil, err
	}
	if len(failed) > 0 {
		return nil, failed[0]
	}
	return loaded, nil
}

// LoadPathReporting is LoadPath reading past a file that can't be read or decoded: each such file
// is returned in failed, in file order, and the specs of the others load, as the router's loaders
// skip it beside its siblings. err is a path that can't be listed.
func LoadPathReporting(path string) (loaded map[string]Loaded, failed []error, err error) {
	files, err := specFiles(path)
	if err != nil {
		return nil, nil, err
	}
	loaded = map[string]Loaded{}
	for _, file := range files {
		specs, err := loadFile(file)
		if err != nil {
			failed = append(failed, err)
			continue
		}
		for _, entry := range specs {
			loaded[entry.Spec.Index] = entry
		}
	}
	return loaded, failed, nil
}

// loadFile decodes one proposal file's specs, all or none: a spec that doesn't decode fails the
// file, as it fails the router's decoding of it.
func loadFile(file string) ([]Loaded, error) {
	contents, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var proposal struct {
		Proposal struct {
			Specs []json.RawMessage `json:"specs"`
		} `json:"proposal"`
	}
	if err := json.Unmarshal(contents, &proposal); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	specs := make([]Loaded, 0, len(proposal.Proposal.Specs))
	for _, raw := range proposal.Proposal.Specs {
		var spec spectypes.Spec
		if err := json.Unmarshal(raw, &spec); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		specs = append(specs, Loaded{Spec: spec, File: file, Strict: strictFinding(spec)})
	}
	return specs, nil
}

// Validate checks every loaded spec's `errors` section, the strict decoding first; findings are in
// spec order.
func Validate(loaded map[string]Loaded) []Finding {
	specs := make(map[string]spectypes.Spec, len(loaded))
	indexes := make([]string, 0, len(loaded))
	for index, entry := range loaded {
		specs[index] = entry.Spec
		indexes = append(indexes, index)
	}
	sort.Strings(indexes)
	findings := make([]Finding, 0, len(indexes))
	for _, index := range indexes {
		findings = append(findings, own(specs, index, loaded[index].Strict)...)
	}
	return findings
}

// specFiles is path itself, or a directory's top-level *.json files: specs live flat at a spec
// repository's root (lava-specs' guards read ^[^/]+\.json$), and what sits below is tooling, such
// as skill fixtures, not specs.
func specFiles(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []string{path}, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			files = append(files, filepath.Join(path, entry.Name()))
		}
	}
	sort.Strings(files)
	return files, nil
}
