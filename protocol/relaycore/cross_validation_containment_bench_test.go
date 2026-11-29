package relaycore

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// BenchmarkContainedConsensus measures the comparison a request pays when its replies' hashes
// differ: two full-block replies of about 20 KB, one with a field added to every transaction.
func BenchmarkContainedConsensus(b *testing.B) {
	withTimestamp := containmentBlock(b, []string{"blockTimestamp"}, nil)
	plain := containmentBlock(b, nil, nil)
	results := []common.RelayResult{containmentResult("fuller", "", withTimestamp), containmentResult("plain", "", plain)}
	for i := range results {
		results[i].ResponseHash = responseContentHash(results[i].Reply.Data)
	}
	quorum := func(count int, _ map[string]int) bool { return count >= 2 }
	b.SetBytes(int64(len(withTimestamp) + len(plain)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !selectContainedWinner(results, quorum).found {
			b.Fatal("no winner")
		}
	}
}

// BenchmarkCanonicalHashPair is the cost the same two replies already pay on arrival, for scale.
func BenchmarkCanonicalHashPair(b *testing.B) {
	withTimestamp := containmentBlock(b, []string{"blockTimestamp"}, nil)
	plain := containmentBlock(b, nil, nil)
	b.SetBytes(int64(len(withTimestamp) + len(plain)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = canonicalResponseHash(withTimestamp)
		_ = canonicalResponseHash(plain)
	}
}
