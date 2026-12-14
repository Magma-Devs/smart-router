package rpcInterfaceMessages

import (
	"cmp"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
)

// redactValues replaces every stretch of text that one of values covers with [REDACTED:<n>], n the
// number of bytes taken out, in one pass over text. Where two places that hold a value overlap, the
// whole stretch they cover goes, under one marker; two that only touch keep a marker each. A text no
// value is in is returned as is. values is left as it is.
//
// Searching for each value in turn costs the number of values times the length of the text: seconds
// for a write of 16,000 values whose node echoes it, and a write can be 4 MiB (MAG-6270). Here a value
// longer than the text cannot be in it, and a value longer than half the text covers one stretch,
// from where it first occurs to the end of where it last does (longValueStretch): one pass over the
// text, which is shorter than twice the value, and no memory, so the passes of all such values
// together read less than twice their total length. The rest, each at most half the text, are found
// together by one automaton (valuesAutomaton), which takes 13 bytes for each of their bytes. So a
// line that holds a write's one long value, such as the write itself or a node's echo of it, builds
// no automaton, and a short line, such as a node's error message, builds one of the short values
// alone.
func redactValues(text string, values []string) string {
	if text == "" {
		return text
	}
	// The short values, each once where it repeats the one before it, as an opaque body's pieces do.
	shortCount, previous := 0, ""
	for _, value := range values {
		if value != "" && 2*len(value) <= len(text) && value != previous {
			shortCount, previous = shortCount+1, value
		}
	}
	short := make([]string, 0, shortCount)
	var long []valuesSpan
	previous = ""
	for _, value := range values {
		switch {
		case value == "" || len(value) > len(text):
		case 2*len(value) > len(text):
			if stretch, ok := longValueStretch(text, value); ok {
				long = append(long, stretch)
			}
		case value != previous:
			short, previous = append(short, value), value
		}
	}
	var automaton *valuesAutomaton
	if len(short) > 0 {
		var ok bool
		if automaton, ok = newValuesAutomaton(short); !ok {
			// More bytes of values than a node number can count: none of them may reach the line.
			return OpaqueBodyForLog(len(text))
		}
	}
	if automaton == nil && len(long) == 0 {
		return text
	}

	// The automaton's stretches come in order and apart; the long values' are merged in by where
	// each starts, and a stretch that overlaps the one before joins it.
	slices.SortFunc(long, func(a, b valuesSpan) int { return cmp.Compare(a.start, b.start) })
	var redacted strings.Builder
	kept := 0
	write := func(span valuesSpan) {
		if kept == 0 {
			redacted.Grow(len(text))
		}
		redacted.WriteString(text[kept:span.start])
		redacted.WriteString(OpaqueBodyForLog(span.end - span.start))
		kept = span.end
	}
	current, open := valuesSpan{}, false
	add := func(span valuesSpan) {
		switch {
		case !open:
			current, open = span, true
		case span.start < current.end:
			current.end = max(current.end, span.end)
		default:
			write(current)
			current = span
		}
	}
	if automaton != nil {
		automaton.spans(text, func(span valuesSpan) {
			for len(long) > 0 && long[0].start <= span.start {
				add(long[0])
				long = long[1:]
			}
			add(span)
		})
	}
	for _, span := range long {
		add(span)
	}
	if !open {
		return text
	}
	write(current)
	redacted.WriteString(text[kept:])
	return redacted.String()
}

// longValueStretch is the stretch of text value covers, value being longer than half of text, and
// false when text does not hold it. Every two places such a value occurs overlap, so together they
// cover one stretch: from the first place to the end of the last.
//
// The places are found by a rolling hash of each value-long window of text (Rabin-Karp), in one pass
// from the start: a window whose hash is value's is compared with value, until the first that holds
// it, and after that only the last window whose hash is value's is, at the end. The hash is a
// polynomial modulo the prime 2^61-1 at a point picked at random for each call, so no text can be
// written to make many windows match value's hash without holding it: the pass reads text once. A
// window that holds value always has its hash, so the stretch does not depend on the point picked.
func longValueStretch(text, value string) (valuesSpan, bool) {
	return longValueStretchAt(text, value, rand.Uint64N(rollingHashPrime-256)+256)
}

// longValueStretchAt is longValueStretch with the hash taken at point, below rollingHashPrime.
func longValueStretchAt(text, value string, point uint64) (valuesSpan, bool) {
	m := len(value)
	last := len(text) - m
	if m == 0 || last < 0 {
		return valuesSpan{}, false
	}
	// A window's hash: each byte times point to the power of how many bytes come after it in the
	// window. top is point^m, what a byte is worth once it has left the window.
	top := rollingHashPower(point, m)
	var want, h uint64
	for i := 0; i < m; i++ {
		want = rollingHashAdd(rollingHashMultiply(want, point), uint64(value[i]))
		h = rollingHashAdd(rollingHashMultiply(h, point), uint64(text[i]))
	}
	first, lastHit := -1, -1
	for at := 0; ; at++ {
		if h == want {
			if first >= 0 {
				lastHit = at
			} else if text[at:at+m] == value {
				first = at
			}
		}
		if at == last {
			break
		}
		// Take in text[at+m], drop text[at].
		h = rollingHashSubtract(rollingHashAdd(rollingHashMultiply(h, point), uint64(text[at+m])), rollingHashMultiply(uint64(text[at]), top))
	}
	switch {
	case first < 0:
		return valuesSpan{}, false
	case lastHit < 0:
		return valuesSpan{start: first, end: first + m}, true
	case text[lastHit:lastHit+m] == value:
		return valuesSpan{start: first, end: lastHit + m}, true
	}
	// The last hit was a window that only shares value's hash, as rare as the point picked is unlucky:
	// the last place is the last window before it that holds value, found from that end with the
	// hash taken the other way round, a byte times point to the power of how many come before it.
	reversed := func(s string) uint64 {
		var h uint64
		for i := len(s) - 1; i >= 0; i-- {
			h = rollingHashAdd(rollingHashMultiply(h, point), uint64(s[i]))
		}
		return h
	}
	want, h = reversed(value), reversed(text[lastHit-1:lastHit-1+m])
	for at := lastHit - 1; at > first; at-- {
		if h == want && text[at:at+m] == value {
			return valuesSpan{start: first, end: at + m}, true
		}
		// Take in text[at-1], drop text[at+m-1].
		h = rollingHashSubtract(rollingHashAdd(rollingHashMultiply(h, point), uint64(text[at-1])), rollingHashMultiply(uint64(text[at+m-1]), top))
	}
	return valuesSpan{start: first, end: first + m}, true
}

// rollingHashPower is base^exponent modulo rollingHashPrime, for base below it.
func rollingHashPower(base uint64, exponent int) uint64 {
	result := uint64(1)
	for ; exponent > 0; exponent >>= 1 {
		if exponent&1 == 1 {
			result = rollingHashMultiply(result, base)
		}
		base = rollingHashMultiply(base, base)
	}
	return result
}

// rollingHashPrime is the modulus of longValueStretch's hash, the Mersenne prime 2^61-1, so that a
// product of two residues fits 122 bits and reduces with a shift and an add.
const rollingHashPrime = 1<<61 - 1

// rollingHashMultiply is a*b modulo rollingHashPrime, for a and b below it.
func rollingHashMultiply(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	// a*b = hi*2^64 + lo, and 2^61 is 1 modulo the prime: add the bits from 61 up to those below.
	r := (hi<<3 | lo>>61) + lo&rollingHashPrime
	for r >= rollingHashPrime {
		r -= rollingHashPrime
	}
	return r
}

// rollingHashAdd is a+b modulo rollingHashPrime, for a and b below it.
func rollingHashAdd(a, b uint64) uint64 {
	r := a + b
	if r >= rollingHashPrime {
		r -= rollingHashPrime
	}
	return r
}

// rollingHashSubtract is a-b modulo rollingHashPrime, for a and b below it.
func rollingHashSubtract(a, b uint64) uint64 {
	if a >= b {
		return a - b
	}
	return a + rollingHashPrime - b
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
		// Checked before the sum, which a 32-bit int could not hold.
		if len(value) >= math.MaxInt32-total {
			return nil, false
		}
		total += len(value)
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
