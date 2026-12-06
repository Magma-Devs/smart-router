package relaycore

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// TestFailedRelayLine_WithoutAClassification_MAG5998: a failed relay with no protocol error to
// classify writes its one line plain, at ERROR, and counts nothing.
func TestFailedRelayLine_WithoutAClassification_MAG5998(t *testing.T) {
	counted := 0
	common.SetErrorMetricsCallback(func(_ uint32, _, _ string, _ bool, _, _ string, _ common.ErrorSource) { counted++ })
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)

	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()
	utils.ClearDebugLogBuffer()
	_, err := rp.buildFailureResult(nil)
	require.ErrorContains(t, err, "failed relay, insufficient results")

	var lines []map[string]any
	for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 1000) {
		var fields map[string]any
		if json.Unmarshal(record, &fields) == nil && fields["message"] == "failed relay, insufficient results" {
			lines = append(lines, fields)
		}
	}
	require.Len(t, lines, 1, "one line for the relay")
	require.Equal(t, "error", lines[0]["level"])
	require.NotContains(t, lines[0], "error_name", "nothing classified it")
	require.Zero(t, counted, "the error metric counts no unclassified relay")
}
