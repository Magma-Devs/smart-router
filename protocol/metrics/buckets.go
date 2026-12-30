package metrics

// latencyBuckets is the shared histogram bucket set for all latency metrics
// in milliseconds. Starting at 1ms ensures cache hits (0–5ms) and fast
// in-process operations are resolved into distinct buckets rather than being
// collapsed into a single catch-all ≤10ms bucket.
var latencyBuckets = []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000}

// ownLatencyBuckets measures the router's own part of a request in milliseconds. Most of it is below
// the 1 ms where latencyBuckets start.
var ownLatencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 1000, 5000}

// inflightMergeWaitBuckets times a request's wait for another request's answer, in milliseconds.
// The wait ends at --inflight-merge-wait, 1 s unless it is set.
var inflightMergeWaitBuckets = []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000}

// inflightMergeClaimBuckets times the one store call that takes a merge claim, in milliseconds. It
// runs within --cache-timeout, 50 ms unless it is set.
var inflightMergeClaimBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 25, 50, 100, 250}

// messageBytesBuckets sizes client requests and replies from 64 B to 64 MiB in steps of 4.
var messageBytesBuckets = []float64{1 << 6, 1 << 8, 1 << 10, 1 << 12, 1 << 14, 1 << 16, 1 << 18, 1 << 20, 1 << 22, 1 << 24, 1 << 26}

// servedLagBuckets counts the blocks a served answer was behind the chain head: 0 is an answer at
// the head, and 10 and 40 are consistency limits a fast chain's spec sets.
var servedLagBuckets = []float64{0, 1, 2, 5, 10, 20, 40, 80, 160, 640}

// cacheLatestHitAgeBuckets times how old a cached answer about the newest block is, in milliseconds.
// A chain's short lifetime is 0.625 s or an eighth of a block, and a hold ends at one block:
// 6000, 13000 and 20000 are block times of slow chains.
var cacheLatestHitAgeBuckets = []float64{100, 250, 625, 1000, 1500, 3000, 6000, 10000, 13000, 20000, 60000}

// cacheEntryBytesBuckets sizes cache entries from 1 KiB to 64 MiB in steps of 4, so a
// 1 MiB entry cap (--cache-max-entry-bytes) falls on a bucket boundary.
var cacheEntryBytesBuckets = []float64{1 << 10, 1 << 12, 1 << 14, 1 << 16, 1 << 18, 1 << 20, 1 << 22, 1 << 24, 1 << 26}
