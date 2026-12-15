package chainlib

import (
	"context"
	"testing"
	"time"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// TestSeparateAddonsExtensionsArchiveIsExtension documents the classification the
// router-extension: archive directive relies on. "archive" is registered only in the extension set
// (no shipped spec puts it in allowedAddons), so SeparateAddonsExtensions classifies it as an
// extension instead of swallowing it as an addon — which is why the directive header is honored
// and resolves to an archive extension rather than being dropped.
func TestSeparateAddonsExtensionsArchiveIsExtension(t *testing.T) {
	bcp := BaseChainParser{
		// Mirrors the ethereum spec: archive lives in the extension set; addons are debug/trace/bundler.
		allowedAddons:     map[string]bool{"": true, "debug": true, "trace": true, "bundler": true},
		allowedExtensions: map[string]struct{}{"archive": {}},
	}

	addons, extensions, err := bcp.SeparateAddonsExtensions(context.Background(), []string{"archive"})
	require.NoError(t, err)
	require.Empty(t, addons, "archive must not be classified as an addon")
	require.Equal(t, []string{"archive"}, extensions, "archive must be classified as an extension so the directive is honored")
}

// An add-on the spec does not define is charged to unsupported-addon. The router
// meets this error while building the node's connection, before any verification,
// and would otherwise publish it as a connection failure.
func TestSeparateAddonsExtensionsUnknownIsUnsupportedAddon(t *testing.T) {
	bcp := BaseChainParser{
		allowedAddons:     map[string]bool{"": true, "debug": true},
		allowedExtensions: map[string]struct{}{"archive": {}},
		spec:              spectypes.Spec{Index: "ETH1"},
	}

	utils.EnableDebugLogBuffer(10000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	_, _, err := bcp.SeparateAddonsExtensions(context.Background(), []string{"archiv"})
	require.ErrorContains(t, err, "is neither an addon or an extension")
	require.Equal(t, CheckUnsupportedAddon, FailedCheck(err))
	// The error goes back to the caller, and the pass warns about the name. It writes no
	// ERROR line of its own, which came to one per name on every pass (MAG-5731).
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		require.NotContains(t, string(line), "neither an addon or an extension")
	}
}
