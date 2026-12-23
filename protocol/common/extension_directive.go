package common

import "strings"

// NoExtensions, alone in a router-extension header, asks for a request without the extensions the
// router would add to it.
const NoExtensions = "none"

// AsksForNoExtensions reports whether a router-extension header asks for NoExtensions. Beside another
// name it asks for nothing: it is one more name the spec does not define.
func AsksForNoExtensions(header string) bool {
	names := RequestedExtensionNames(header)
	return len(names) == 1 && names[0] == NoExtensions
}

// RequestedExtensionNames reads the value of a router-extension header: the names it lists, in lower
// case, which is how specs write them, without the space around a comma and without empty names.
func RequestedExtensionNames(header string) []string {
	var names []string
	for _, name := range strings.Split(strings.ToLower(header), ",") {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	return names
}
