package keeper

import (
	types "github.com/magma-Devs/smart-router/types/spec"
)

// WriteMethod is one entry of the write-method lock's table, as the spec validator exports it
// (PRD §4.5, MAG-5604): lava-specs' stateful check reads this table instead of its own list.
type WriteMethod struct {
	Interface    string   `json:"interface"`
	Verb         string   `json:"verb,omitempty"`
	InternalPath string   `json:"internal_path,omitempty"`
	Name         string   `json:"name"`
	Specs        []string `json:"specs,omitempty"`
}

// WriteMethods is a copy of the table the write-method lock enforces (writeMethodsTable).
func WriteMethods() []WriteMethod {
	methods := make([]WriteMethod, 0, len(writeMethodsTable))
	for _, method := range writeMethodsTable {
		methods = append(methods, WriteMethod{
			Interface:    method.Interface,
			Verb:         method.Verb,
			InternalPath: method.InternalPath,
			Name:         method.Name,
			Specs:        append([]string(nil), method.Specs...),
		})
	}
	return methods
}

// LoadsStateful reports whether the router loads api, of a collection on apiInterface with verb and
// internalPath, stateful on spec index of catalog: the spec marks it stateful or send_once, or the
// write-method lock's table lists it for index (PRD §5.3). The spec validator reads it to know which
// apis are a chain's writes (PRD §4.4, MAG-5848).
func LoadsStateful(catalog map[string]types.Spec, index, apiInterface, verb, internalPath string, api *types.Api) bool {
	if api == nil {
		return false
	}
	if api.Category.Stateful == StatefulAllProviders || api.Category.SendOnce {
		return true
	}
	method, listed := writeMethods()[writeMethodKey(apiInterface, verb, internalPath, api.Name)]
	return listed && appliesTo(method, index, catalog)
}
