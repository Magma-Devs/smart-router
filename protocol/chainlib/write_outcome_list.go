package chainlib

import "strings"

// MaxBatchHeaderValues is how many values a batch's per-request header lists before it ends with
// BatchHeaderSeeLog (rulebook Part I R-O: "Each list holds at most 100 values; a longer batch carries
// the first 100 and then see-log").
const MaxBatchHeaderValues = 100

// BatchHeaderSeeLog ends a batch's per-request header that has more than MaxBatchHeaderValues
// values: the rest are in the request's log line.
const BatchHeaderSeeLog = "see-log"

// BatchHeaderList is a batch's per-request header (Router-Write-Outcome, Router-Tx-Hash): values in
// the batch's order, comma-separated, the first MaxBatchHeaderValues and then BatchHeaderSeeLog when
// there are more (Part I R-O). It is the one builder of that list; every reply that carries one, the
// router's refusals and a batch put back together alike, calls it.
func BatchHeaderList(values []string) string {
	if len(values) > MaxBatchHeaderValues {
		values = append(append([]string(nil), values[:MaxBatchHeaderValues]...), BatchHeaderSeeLog)
	}
	return strings.Join(values, ", ")
}

// WriteOutcomeList is a batch's Router-Write-Outcome when every write in it has the same outcome, as
// in a refused batch (Part I R-C: "Lava-Write-Outcome then carries one value per element, not_sent
// for each write element"): outcome for each request writes marks, "-" for any other (R-O), through
// BatchHeaderList. writes is one entry per request in the batch's order, notifications included.
func WriteOutcomeList(writes []bool, outcome string) string {
	values := make([]string, len(writes))
	for i, write := range writes {
		if write {
			values[i] = outcome
		} else {
			values[i] = "-"
		}
	}
	return BatchHeaderList(values)
}
