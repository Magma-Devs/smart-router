package chainlib

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A batch's per-request header lists every value up to 100, in the batch's order; past 100 it carries
// the first 100 and then see-log (rulebook Part I R-O), and the caller's values are left as they were.
func TestBatchHeaderList(t *testing.T) {
	require.Empty(t, BatchHeaderList(nil))
	require.Equal(t, "accepted", BatchHeaderList([]string{"accepted"}))
	require.Equal(t, "-, accepted, unknown", BatchHeaderList([]string{"-", "accepted", "unknown"}))

	full := make([]string, MaxBatchHeaderValues)
	for i := range full {
		full[i] = "-"
	}
	require.Len(t, strings.Split(BatchHeaderList(full), ", "), MaxBatchHeaderValues, "exactly 100 values carry no see-log")

	long := append(append([]string(nil), full...), "rejected")
	values := strings.Split(BatchHeaderList(long), ", ")
	require.Len(t, values, MaxBatchHeaderValues+1)
	require.Equal(t, BatchHeaderSeeLog, values[MaxBatchHeaderValues], "the 101st value is past the cap")
	require.Equal(t, "rejected", long[MaxBatchHeaderValues], "the caller's values are not touched")
}

// A refused batch's Router-Write-Outcome: the outcome for each write and - for any other request, in
// the batch's order (Part I R-C, R-O).
func TestWriteOutcomeList(t *testing.T) {
	require.Equal(t, "not_sent, -, not_sent", WriteOutcomeList([]bool{true, false, true}, "not_sent"))
	require.Equal(t, "-, -", WriteOutcomeList([]bool{false, false}, "not_sent"))

	long := make([]bool, MaxBatchHeaderValues+5)
	long[0] = true
	values := strings.Split(WriteOutcomeList(long, "not_sent"), ", ")
	require.Len(t, values, MaxBatchHeaderValues+1)
	require.Equal(t, "not_sent", values[0])
	require.Equal(t, BatchHeaderSeeLog, values[MaxBatchHeaderValues])
}
