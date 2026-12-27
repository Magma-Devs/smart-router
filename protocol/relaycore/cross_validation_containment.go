package relaycore

import (
	"bytes"
	"encoding/json"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// Containment is the second cross-validation comparison, tried only when no response hash reaches
// the quorum. A reply wins when enough providers sent everything in it: every value it carries is
// in their replies at the same path with the same literal, and they may carry more. Providers of
// one chain add fields the others do not send (a transaction's blockTimestamp), which splits
// identical data into different hashes.
//
// The delivered reply is one provider's bytes, unchanged, and every value in it was sent by each
// provider counted toward the quorum.
const (
	// containmentFloor is the smallest share of a fuller reply that a contained reply may be, in
	// leaf values. An empty or header-only reply is contained by every fuller one and must not win.
	containmentFloor = 0.75
	// containmentMaxReplyBytes bounds the replies the comparison decodes; larger ones stay on the
	// hash comparison alone.
	containmentMaxReplyBytes = 8 << 20
	// containmentMaxPaths bounds the field paths a comparison reports.
	containmentMaxPaths = 5
)

// decodeSingleJSONValue decodes data as exactly one JSON value, numbers kept as their literal
// (json.Number). It is the decode canonicalResponseHash hashes from, so both comparisons read a
// reply the same way.
func decodeSingleJSONValue(data []byte) (value interface{}, ok bool) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, false
	}
	return value, true
}

// replyRelation is how two decoded replies compare, leaf by leaf.
type replyRelation struct {
	conflict     bool     // a path both carry holds different values, types or array lengths
	conflictPath string   // the first such path
	shared       int      // leaves both carry with the same value
	onlyA, onlyB int      // leaves only one side carries
	onlyAPaths   []string // up to containmentMaxPaths distinct paths only a carries
	onlyBPaths   []string
}

// aContainsB reports whether a carries every value of b.
func (r replyRelation) aContainsB() bool { return !r.conflict && r.onlyB == 0 }

// share is the part of the fuller reply the two have in common.
func (r replyRelation) share() float64 {
	fuller := r.shared + r.onlyA
	if r.onlyB > r.onlyA {
		fuller = r.shared + r.onlyB
	}
	if fuller == 0 {
		return 0
	}
	return float64(r.shared) / float64(fuller)
}

// agrees reports whether the two replies say the same thing where both speak, and neither is a
// hollow version of the other.
func (r replyRelation) agrees() bool { return !r.conflict && r.share() >= containmentFloor }

// supports reports whether a, as a quorum vote, confirms all of b.
func (r replyRelation) supports() bool { return r.aContainsB() && r.share() >= containmentFloor }

func compareReplies(a, b interface{}) replyRelation {
	var r replyRelation
	compareReplyValues(a, b, "", &r)
	return r
}

func compareReplyValues(a, b interface{}, path string, r *replyRelation) {
	if r.conflict {
		return
	}
	switch av := a.(type) {
	case map[string]interface{}:
		bv, ok := b.(map[string]interface{})
		if !ok {
			r.setConflict(path)
			return
		}
		if len(av) == 0 && len(bv) == 0 {
			r.shared++
			return
		}
		// Keys are walked in sorted order, so the conflict named and the paths kept within
		// containmentMaxPaths are the same on every run for the same replies. The walk stops at
		// the first conflict, so a field one reply alone carries is named only if it sorts before it.
		for _, key := range sortedReplyKeys(av, nil) {
			childPath := joinReplyPath(path, key)
			if bChild, both := bv[key]; both {
				compareReplyValues(av[key], bChild, childPath, r)
				continue
			}
			r.onlyA += countReplyLeaves(av[key])
			r.onlyAPaths = appendReplyPath(r.onlyAPaths, childPath)
		}
		for _, key := range sortedReplyKeys(bv, av) {
			r.onlyB += countReplyLeaves(bv[key])
			r.onlyBPaths = appendReplyPath(r.onlyBPaths, joinReplyPath(path, key))
		}
	case []interface{}:
		bv, ok := b.([]interface{})
		if !ok || len(av) != len(bv) {
			r.setConflict(path)
			return
		}
		if len(av) == 0 {
			r.shared++
			return
		}
		for i := range av {
			compareReplyValues(av[i], bv[i], path+"[*]", r)
		}
	default:
		// Scalars: string, json.Number, bool, nil. Numbers compare by literal, as the hash does.
		if a != b {
			r.setConflict(path)
			return
		}
		r.shared++
	}
}

// sortedReplyKeys is object's keys that skip does not hold, in sorted order. A nil skip skips none.
func sortedReplyKeys(object, skip map[string]interface{}) []string {
	var keys []string
	if skip == nil {
		keys = make([]string, 0, len(object))
	}
	for key := range object {
		if _, skipped := skip[key]; !skipped {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func (r *replyRelation) setConflict(path string) {
	if r.conflict {
		return
	}
	r.conflict = true
	if path == "" {
		path = "."
	}
	r.conflictPath = path
}

func joinReplyPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func appendReplyPath(paths []string, path string) []string {
	if len(paths) >= containmentMaxPaths {
		return paths
	}
	for _, seen := range paths {
		if seen == path {
			return paths
		}
	}
	return append(paths, path)
}

// countReplyLeaves counts the scalar values under v; an empty object or array counts as one.
func countReplyLeaves(v interface{}) int {
	switch tv := v.(type) {
	case map[string]interface{}:
		if len(tv) == 0 {
			return 1
		}
		n := 0
		for _, child := range tv {
			n += countReplyLeaves(child)
		}
		return n
	case []interface{}:
		if len(tv) == 0 {
			return 1
		}
		n := 0
		for _, child := range tv {
			n += countReplyLeaves(child)
		}
		return n
	default:
		return 1
	}
}

// containmentCandidate is one distinct reply among a request's successful results.
type containmentCandidate struct {
	hash        [32]byte
	result      common.RelayResult
	value       interface{}
	leaves      int
	count       int
	groupCounts map[string]int
}

// containedWinner is the outcome of selectContainedWinner.
type containedWinner struct {
	found          bool
	result         common.RelayResult
	hash           [32]byte
	count          int
	groupCounts    map[string]int
	share          float64  // the delivered reply as a share of its fullest supporter
	toleratedPaths []string // paths supporters carry and the delivered reply does not
	// Diagnostics for a failure, from the two most common distinct replies:
	conflictPath  string
	oneSidedPaths []string
}

// selectContainedWinner picks the reply to deliver when no response hash reached the quorum: the
// reply with the most content among those that enough providers contain. quorum is the active
// quorum rule over a supporter count and its per-group breakdown (hashQuorumReached). Two such
// replies that contradict each other, or tie on content and support, name no winner.
//
// It is a pure function of its inputs so the selection matrix is unit-tested directly.
func selectContainedWinner(results []common.RelayResult, quorum func(count int, groupCounts map[string]int) bool) containedWinner {
	candidates := containmentCandidates(results)
	var w containedWinner
	if len(candidates) < 2 {
		return w
	}

	relations := make(map[[2]int]replyRelation, len(candidates)*len(candidates))
	relation := func(i, j int) replyRelation {
		key := [2]int{i, j}
		if rel, done := relations[key]; done {
			return rel
		}
		rel := compareReplies(candidates[i].value, candidates[j].value)
		relations[key] = rel
		return rel
	}

	type qualified struct {
		index       int
		count       int
		groupCounts map[string]int
		share       float64
		tolerated   []string
	}
	var qualifying []qualified
	for c := range candidates {
		q := qualified{index: c, count: candidates[c].count, groupCounts: make(map[string]int, len(candidates[c].groupCounts)), share: 1}
		for group, n := range candidates[c].groupCounts {
			q.groupCounts[group] = n
		}
		for s := range candidates {
			if s == c {
				continue
			}
			rel := relation(s, c)
			if !rel.supports() {
				continue
			}
			q.count += candidates[s].count
			for group, n := range candidates[s].groupCounts {
				q.groupCounts[group] += n
			}
			if rel.share() < q.share {
				q.share = rel.share()
			}
			for _, path := range rel.onlyAPaths {
				q.tolerated = appendReplyPath(q.tolerated, path)
			}
		}
		if q.count > candidates[c].count && quorum(q.count, q.groupCounts) {
			qualifying = append(qualifying, q)
		}
	}

	// Two quorums that contradict each other on a value are a dispute, whatever their sizes.
	disputed := false
	for i := range qualifying {
		for j := i + 1; j < len(qualifying); j++ {
			if relation(qualifying[i].index, qualifying[j].index).conflict {
				disputed = true
			}
		}
	}

	best := -1
	tied := false
	for i, q := range qualifying {
		leaves := candidates[q.index].leaves
		switch {
		case best < 0, leaves > candidates[qualifying[best].index].leaves,
			leaves == candidates[qualifying[best].index].leaves && q.count > qualifying[best].count:
			best, tied = i, false
		case leaves == candidates[qualifying[best].index].leaves && q.count == qualifying[best].count:
			tied = true
		}
	}

	if best >= 0 && !tied && !disputed {
		q := qualifying[best]
		w.found = true
		w.result = candidates[q.index].result
		w.hash = candidates[q.index].hash
		w.count, w.groupCounts, w.share, w.toleratedPaths = q.count, q.groupCounts, q.share, q.tolerated
		sort.Strings(w.toleratedPaths)
		return w
	}

	// No winner: say where the two most common replies differ, so a failure names the field.
	w = containedWinner{}
	rel := relation(0, 1)
	w.conflictPath = rel.conflictPath
	w.oneSidedPaths = append(append([]string{}, rel.onlyAPaths...), rel.onlyBPaths...)
	if len(w.oneSidedPaths) > containmentMaxPaths {
		w.oneSidedPaths = w.oneSidedPaths[:containmentMaxPaths]
	}
	sort.Strings(w.oneSidedPaths)
	return w
}

// containmentCandidates groups the successful results by response hash and decodes each distinct
// reply once. A reply that is empty, over containmentMaxReplyBytes or not one JSON value takes no
// part. The order is by count, then hash, so the result does not depend on arrival order.
func containmentCandidates(results []common.RelayResult) []containmentCandidate {
	index := make(map[[32]byte]int)
	var candidates []containmentCandidate
	for _, result := range results {
		if result.Reply == nil || len(result.Reply.Data) == 0 || len(result.Reply.Data) > containmentMaxReplyBytes {
			continue
		}
		hash := result.ResponseHash
		if hash == ([32]byte{}) {
			hash = responseContentHash(result.Reply.Data)
		}
		if i, seen := index[hash]; seen {
			candidates[i].count++
			candidates[i].groupCounts[quorumGroupOf(result)]++
			continue
		}
		value, ok := decodeSingleJSONValue(result.Reply.Data)
		if !ok {
			continue
		}
		index[hash] = len(candidates)
		candidates = append(candidates, containmentCandidate{
			hash:        hash,
			result:      result,
			value:       value,
			leaves:      countReplyLeaves(value),
			count:       1,
			groupCounts: map[string]int{quorumGroupOf(result): 1},
		})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].count != candidates[j].count {
			return candidates[i].count > candidates[j].count
		}
		return bytes.Compare(candidates[i].hash[:], candidates[j].hash[:]) < 0
	})
	return candidates
}

// crossValidationConsensus keeps the delivered reply of a cross-validation request, so every later
// comparison against it (the agreeing and disagreeing lists, the mismatch surface, the straggler
// watcher) uses one rule and decodes each reply once. It has its own lock: the watcher reads it
// after the reply, outside the processor's lock.
type crossValidationConsensus struct {
	lock    sync.Mutex
	hash    [32]byte
	data    []byte
	value   interface{}
	decoded bool
	usable  bool
	verdict map[[32]byte]bool
}

func (c *crossValidationConsensus) set(hash [32]byte, data []byte) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.hash, c.data = hash, data
	c.value, c.decoded, c.usable = nil, false, false
	c.verdict = nil
}

// agrees reports whether a reply agrees with the delivered one: the same hash, or no conflicting
// value and neither a hollow version of the other. Against a consensus this processor did not
// record, or the empty-reply fallback, only the same hash agrees.
func (c *crossValidationConsensus) agrees(consensusHash, hash [32]byte, data []byte) bool {
	if hash == consensusHash {
		return true
	}
	if consensusHash == ([32]byte{}) || hash == ([32]byte{}) || len(data) == 0 || len(data) > containmentMaxReplyBytes {
		return false
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.hash != consensusHash || len(c.data) == 0 || len(c.data) > containmentMaxReplyBytes {
		return false
	}
	if verdict, known := c.verdict[hash]; known {
		return verdict
	}
	if !c.decoded {
		c.value, c.usable = decodeSingleJSONValue(c.data)
		c.decoded = true
	}
	verdict := false
	if c.usable {
		if value, ok := decodeSingleJSONValue(data); ok {
			verdict = compareReplies(value, c.value).agrees()
		}
	}
	if c.verdict == nil {
		c.verdict = make(map[[32]byte]bool)
	}
	c.verdict[hash] = verdict
	return verdict
}

// CrossValidationAgrees reports whether a successful result agrees with the consensus reply
// carrying consensusHash. It is the single rule behind the agreeing and disagreeing provider
// lists, the mismatch surface, the compliance record and the straggler outcomes.
func (rp *RelayProcessor) CrossValidationAgrees(consensusHash [32]byte, result common.RelayResult) bool {
	if rp != nil && rp.compareField() != "" {
		// One field is compared: its hash decides alone, and zero is a reply without the field.
		return result.ResponseHash == consensusHash && consensusHash != ([32]byte{})
	}
	if result.ResponseHash == consensusHash {
		return true
	}
	if rp == nil || result.Reply == nil {
		return false
	}
	return rp.crossValidationConsensus.agrees(consensusHash, result.ResponseHash, result.Reply.Data)
}

// formatReplyPaths renders field paths for a log attribute.
func formatReplyPaths(paths []string) string {
	return strings.Join(paths, ",")
}
