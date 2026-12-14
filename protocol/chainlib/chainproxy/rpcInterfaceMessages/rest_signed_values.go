package rpcInterfaceMessages

import (
	"math"
	"slices"
	"strings"
)

// redactValues replaces every stretch of text that one of values covers with [REDACTED:<n>], n the
// number of bytes taken out, in one pass over text (valuesAutomaton). Where two places that hold a
// value overlap, the whole stretch they cover goes, under one marker; two that only touch keep a
// marker each. A text no value is in is returned as is. It takes values over: it drops in place the
// ones that cannot be in text, and sorts the rest.
//
// Searching for each value in turn costs the number of values times the length of the text: seconds
// for a write of 16,000 values whose node echoes it, and a write can be 4 MiB (MAG-6270). This costs
// the length of the text plus the total length of the values that fit in it: a value longer than the
// text cannot be in it, so a short line, such as a node's error message, builds a small automaton
// whatever the request held.
func redactValues(text string, values []string) string {
	if text == "" {
		return text
	}
	fitting := values[:0]
	for _, value := range values {
		if value != "" && len(value) <= len(text) {
			fitting = append(fitting, value)
		}
	}
	if len(fitting) == 0 {
		return text
	}
	automaton, ok := newValuesAutomaton(fitting)
	if !ok {
		// More bytes of values than a node number can count: none of them may reach the line.
		return OpaqueBodyForLog(len(text))
	}
	var redacted strings.Builder
	found, kept := false, 0
	automaton.spans(text, func(span valuesSpan) {
		if !found {
			found = true
			redacted.Grow(len(text))
		}
		redacted.WriteString(text[kept:span.start])
		redacted.WriteString(OpaqueBodyForLog(span.end - span.start))
		kept = span.end
	})
	if !found {
		return text
	}
	redacted.WriteString(text[kept:])
	return redacted.String()
}

// valuesAutomaton finds every place a text holds any of a set of values, in one pass over the text
// (Aho-Corasick).
//
// It is a trie of the values, its nodes numbered breadth first from the root, 0. A node stands for
// the string its path spells. Node u's children are the nodes firstChild[u] up to firstChild[u+1],
// ordered by the byte that leads to each (label), so a child is found by binary search and no node
// holds a map: the automaton takes 13 bytes a node, and has at most one node for each byte of the
// values. Node numbers are int32; newValuesAutomaton refuses a set too long for them.
type valuesAutomaton struct {
	label      []byte
	firstChild []int32
	// fail is the node of the longest proper suffix of u's string that is a node's string too: where
	// the scan carries on when none of u's children reads the next byte.
	fail []int32
	// longest is the length of the longest value u's string ends with, 0 when it ends with none. Every
	// value that ends at a byte of the text is a suffix of the string of the node the scan is at, and
	// the longest of them holds all the others, so one length a node is all a redaction needs.
	longest []int32
	// maxLength is the longest value's length: how far back from where it ends a place can start.
	maxLength int
}

// valuesSpan is a stretch of a text, text[start:end].
type valuesSpan struct{ start, end int }

// newValuesAutomaton builds the automaton of values, and reports false when their total length does
// not fit a node number. An empty value is left out. It sorts values in place.
//
// The trie is built a level at a time from the values sorted: the values whose strings start with a
// node's string are a range of the sorted list, and its children split that range by the byte that
// follows, so building the trie reads each byte of each value once.
func newValuesAutomaton(values []string) (*valuesAutomaton, bool) {
	total := 0
	for _, value := range values {
		total += len(value)
	}
	if total >= math.MaxInt32 {
		return nil, false
	}
	slices.Sort(values)
	sorted := slices.Compact(values)
	if len(sorted) > 0 && sorted[0] == "" {
		sorted = sorted[1:]
	}

	// A node takes a byte of a value, so the values' total length bounds the nodes besides the root.
	nodes, maxLength := 1, 0
	for _, value := range sorted {
		nodes += len(value)
		maxLength = max(maxLength, len(value))
	}
	automaton := &valuesAutomaton{
		label:      make([]byte, 1, nodes),
		firstChild: make([]int32, 0, nodes+1),
		longest:    make([]int32, 1, nodes),
		maxLength:  maxLength,
	}
	// A node of the level being built, and the range of the sorted values its string starts.
	type pending struct{ lo, hi int32 }
	level, next := []pending{{0, int32(len(sorted))}}, []pending(nil)
	for depth := 0; len(level) > 0; depth++ {
		next = next[:0]
		// The level's nodes are numbered in this order, so node u is the u-th to take its children.
		for _, node := range level {
			automaton.firstChild = append(automaton.firstChild, int32(len(automaton.label)))
			k := node.lo
			if k < node.hi && len(sorted[k]) == depth {
				k++ // the node's string is a value; the values after it are longer
			}
			for k < node.hi {
				b := sorted[k][depth]
				end := k + 1
				for end < node.hi && sorted[end][depth] == b {
					end++
				}
				var longest int32
				if len(sorted[k]) == depth+1 {
					longest = int32(depth + 1)
				}
				automaton.label = append(automaton.label, b)
				automaton.longest = append(automaton.longest, longest)
				next = append(next, pending{k, end})
				k = end
			}
		}
		level, next = next, level
	}
	automaton.firstChild = append(automaton.firstChild, int32(len(automaton.label)))

	// Breadth first, so a node's fail node and every node on its way there are done before it.
	automaton.fail = make([]int32, len(automaton.label))
	for u := int32(0); u < int32(len(automaton.label)); u++ {
		for v := automaton.firstChild[u]; v < automaton.firstChild[u+1]; v++ {
			if u != 0 {
				automaton.fail[v] = automaton.next(automaton.fail[u], automaton.label[v])
			}
			if automaton.longest[v] == 0 {
				automaton.longest[v] = automaton.longest[automaton.fail[v]]
			}
		}
	}
	return automaton, true
}

// child is node u's child by byte b, or -1 when u has none.
func (a *valuesAutomaton) child(u int32, b byte) int32 {
	lo, hi := a.firstChild[u], a.firstChild[u+1]
	for lo < hi {
		mid := int32(uint32(lo+hi) >> 1)
		switch label := a.label[mid]; {
		case label < b:
			lo = mid + 1
		case label > b:
			hi = mid
		default:
			return mid
		}
	}
	return -1
}

// next is the node the scan moves to from node u when it reads byte b: the node of the longest
// suffix of u's string followed by b, the root when there is none.
func (a *valuesAutomaton) next(u int32, b byte) int32 {
	for {
		if child := a.child(u, b); child >= 0 {
			return child
		}
		if u == 0 {
			return 0
		}
		u = a.fail[u]
	}
}

// spans calls emit with every stretch of text the values cover, in order: each place a value occurs,
// those that overlap joined into one stretch, those that only touch kept apart.
//
// Each byte of text ends the longest value that ends there, if any. Those stretches come in the
// order of their ends, so a new one holds every pending one that starts at or after it, and can only
// overlap the one before those. A stretch is emitted once no later one can reach it: a later one ends
// after the byte the scan is at and is at most maxLength long, so the stretches pending stay within
// the last maxLength bytes.
func (a *valuesAutomaton) spans(text string, emit func(valuesSpan)) {
	var pending []valuesSpan
	u := int32(0)
	for i := 0; i < len(text); i++ {
		u = a.next(u, text[i])
		if length := int(a.longest[u]); length > 0 {
			span := valuesSpan{start: i + 1 - length, end: i + 1}
			for len(pending) > 0 && pending[len(pending)-1].start >= span.start {
				pending = pending[:len(pending)-1]
			}
			if last := len(pending) - 1; last >= 0 && pending[last].end > span.start {
				pending[last].end = span.end
			} else {
				pending = append(pending, span)
			}
		}
		// The next stretch ends at i+2 or later, so it starts at i+2-maxLength or later.
		for len(pending) > 0 && pending[0].end <= i+2-a.maxLength {
			emit(pending[0])
			pending = pending[1:]
		}
	}
	for _, span := range pending {
		emit(span)
	}
}
