package rpcsmartrouter

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
)

// requireLogStateRestored runs body as a subtest, then requires the process's log state to be the
// package's: debug, as text, with the /debug/logs buffer off. All three are process-wide, and the
// tests after this one log under whatever it leaves.
func requireLogStateRestored(t *testing.T, name string, body func(t *testing.T)) {
	t.Helper()
	t.Run(name, body)
	require.True(t, utils.IsDebugEnabled(), "the test left the process above debug")
	require.False(t, utils.JsonFormat, "the test left the process logging JSON")
	utils.FormatInfo("log state probe")
	require.Empty(t, utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0), "the test left the /debug/logs buffer on")
}
