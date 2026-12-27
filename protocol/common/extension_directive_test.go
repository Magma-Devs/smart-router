package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRouterExtensionHeader(t *testing.T) {
	for _, c := range []struct {
		header string
		names  []string
		none   bool
	}{
		{header: ""},
		{header: " , "},
		{header: "archive", names: []string{"archive"}},
		{header: "Archive", names: []string{"archive"}},
		{header: " archive ", names: []string{"archive"}},
		{header: "debug, archive", names: []string{"debug", "archive"}},
		{header: "debug,\tARCHIVE,", names: []string{"debug", "archive"}},
		{header: "none", names: []string{NoExtensions}, none: true},
		{header: " None ,", names: []string{NoExtensions}, none: true},
		{header: "none,archive", names: []string{NoExtensions, "archive"}},
		{header: "nonesuch", names: []string{"nonesuch"}},
	} {
		require.Equal(t, c.names, RequestedExtensionNames(c.header), "%q", c.header)
		require.Equal(t, c.none, AsksForNoExtensions(c.header), "%q", c.header)
	}
}
