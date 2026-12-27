package rpcInterfaceMessages

import (
	"iter"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
)

// redactValues replaces every stretch of text that one of values covers with [REDACTED:<n>], n the
// number of bytes taken out. Where two places that hold a value overlap, the whole stretch they cover
// goes, under one marker; two that only touch keep a marker each. A text no value is in is returned
// as is. values is left as it is.
//
// Searching the whole text for each value in turn costs the number of values times the length of the
// text: seconds for a write of 16,000 values whose node echoes it, and a write can be 4 MiB
// (MAG-6270). Here:
//
//   - A value longer than the text cannot be in it, and a value the same as the one before it, as an
//     opaque body's repeated piece is, is looked for once.
//   - A value longer than half the text covers one stretch, from where it first occurs to the end of
//     where it last does (longValueStretch): one pass over the text, which is shorter than twice the
//     value, and no memory. Every two such stretches overlap, each being longer than half the text,
//     so together they are one: the long stretch.
//   - A shorter value matters only where one of its places reaches outside the long stretch, so the
//     shorter values are looked for only in the text outside it and the longest one's length into it
//     (valueSearchParts), all of the text when there is no long stretch. Either they are built into an
//     automaton that reads those parts once (valuesAutomaton), or those parts into an index that
//     reads each value until the parts do not hold what it has read (textIndex): whichever keeps
//     less, automatonNodeBytes for each byte of the values or textIndexBytes for the parts, the
//     index only for parts of at most maxTextIndexLength bytes.
//
// So the time is linear in the text and the values, and the memory besides the line written is linear
// in the values, or in the text the long stretch leaves when that is short. A line that holds a
// write, or a node's echo of it, with some text around it, indexes that text and builds no automaton
// of the write's values, however many there are.
func redactValues(text string, values []string) string {
	return redactValuesBy(text, values, searchCheapest)
}

// valuesSearch is how redactValuesBy looks for the values at most half the text long: the cheaper
// way, as redactValues does, or, for the tests, always one way.
type valuesSearch int

const (
	searchCheapest valuesSearch = iota
	searchByTextIndex
	searchByAutomaton
)

// automatonNodeBytes is what valuesAutomaton takes for each byte of its values at most: one node, of a
// label byte and three int32s (firstChild, fail, longest).
const automatonNodeBytes = 1 + 3*4

// textIndexBytes is at most what textIndexSpans keeps to search t bytes of text: the textIndex's states,
// at most two a byte, of three int32s (length, link, firstEdge), one more for the sorted edges
// (edgeStart), and two more for the search (longest, and passDownLinks' order); its edges, at most
// three a byte, of a byte and two int32s in the order they were made, a byte and an int32 sorted
// (sortedByte, sortedTo), and two int32s while they are sorted (each edge's state, and the edges in
// the order of their bytes); for each state while the edges are sorted, the next free place of its
// edges, an int32; and for each byte three int32s (prefix, reach, and passDownLinks' count of the
// states of each length). The byte more covers the first state.
func textIndexBytes(t int) int64 {
	const perByte = 2*(3+1+2+1)*4 + 3*(1+2*4) + 3*(1+4) + 3*2*4 + 3*4
	return perByte * int64(t+1)
}

// maxTextIndexLength is the longest text redactValuesBy indexes. The index is built a byte at a time,
// and each step looks up a state's edge by walking that state's list of them, which is as long as the
// number of different bytes that follow the state's strings in the text, up to 256. On a text of many
// different bytes, such as a binary or random-looking node reply, that makes each byte of the build
// cost far more than a byte of the automaton's scan, and more again once the lists outgrow the CPU's
// caches. Up to this length the build stays within milliseconds; past it, the automaton of the values
// is built, which takes time linear in the values and the text with no such factor.
const maxTextIndexLength = 16 << 10

// cheaperValuesSearch is the way to look for shorter values of shortBytes bytes in all in searched
// bytes of text. The cheaper keeps less: an index of the text, when the text is short enough to index
// quickly (maxTextIndexLength) and the index keeps no more than the automaton of the values would.
func cheaperValuesSearch(searched, shortBytes int) valuesSearch {
	if searched <= maxTextIndexLength && textIndexBytes(searched) <= automatonNodeBytes*int64(shortBytes) {
		return searchByTextIndex
	}
	return searchByAutomaton
}

// redactValuesBy is redactValues, the values at most half the text long looked for as search says.
func redactValuesBy(text string, values []string, search valuesSearch) string {
	n := len(text)
	if n == 0 {
		return text
	}
	long := valuesSpan{start: n, end: n} // the long stretch; empty when no long value is in text
	shortCount, shortBytes, longestShort := 0, 0, 0
	for value := range fittingValues(values, n) {
		if 2*len(value) <= n {
			shortCount, shortBytes, longestShort = shortCount+1, shortBytes+len(value), max(longestShort, len(value))
			continue
		}
		if stretch, ok := longValueStretch(text, value); ok {
			if long.start == long.end {
				long = stretch
			} else {
				long = valuesSpan{start: min(long.start, stretch.start), end: max(long.end, stretch.end)}
			}
		}
	}
	redacted := stretchWriter{text: text}
	outside := n - (long.end - long.start)
	if shortCount == 0 || outside == 0 {
		if long.start < long.end {
			redacted.add(long)
		}
		return redacted.result()
	}

	// The parts of the text a place of the longest shorter value can be in and still reach outside the
	// long stretch hold every place of every shorter value that does.
	parts, count := valueSearchParts(n, long, longestShort)
	searched := 0
	for _, part := range parts[:count] {
		searched += part.end - part.start
	}
	if search == searchCheapest {
		search = cheaperValuesSearch(searched, shortBytes)
	}

	// Both ways find the stretches in the order they start; the long stretch goes in by where it does.
	longPending := long.start < long.end
	emit := func(span valuesSpan) {
		if longPending && long.start <= span.start {
			redacted.add(long)
			longPending = false
		}
		redacted.add(span)
	}
	if search == searchByTextIndex {
		textIndexSpans(text, parts[:count], values, emit)
	} else {
		short := make([]string, 0, shortCount)
		for value := range fittingValues(values, n) {
			if 2*len(value) <= n {
				short = append(short, value)
			}
		}
		automaton, ok := newValuesAutomaton(short)
		if !ok {
			// More bytes of values than a node number can count: none of them may reach the line.
			return OpaqueBodyForLog(n)
		}
		for _, part := range parts[:count] {
			automaton.spans(text[part.start:part.end], func(span valuesSpan) {
				emit(valuesSpan{start: part.start + span.start, end: part.start + span.end})
			})
		}
	}
	if longPending {
		redacted.add(long)
	}
	return redacted.result()
}

// textIndexSpans calls emit with every place one of values at most half of text long occurs in
// parts of text, one or two of them, in the order they start, by the textIndex of the parts.
//
// The index is of the parts one after the other, so a value read through it can be one that only
// reads across where they join, a place text does not hold. Such a place lies inside the long
// stretch, which redactValuesBy writes over anyway: each part reaches the longest value's length
// less one into the long stretch where they join, and the place is no longer than that value, so
// it starts and ends inside the long stretch.
func textIndexSpans(text string, parts []valuesSpan, values []string, emit func(valuesSpan)) {
	n := len(text)
	first, second := text[parts[0].start:parts[0].end], ""
	if len(parts) == 2 {
		second = text[parts[1].start:parts[1].end]
	}
	index := newTextIndex(first, second)
	// longest[s] is first the longest value whose reading ends at state s; then, once passed down the
	// links, the longest value that ends wherever s's strings do.
	longest := make([]int32, len(index.length))
	for value := range fittingValues(values, n) {
		if 2*len(value) <= n {
			if s, ok := index.read(value); ok {
				longest[s] = max(longest[s], int32(len(value)))
			}
		}
	}
	index.passDownLinks(longest)
	// Every place that ends at a byte lies in the longest that does. reach[i] is one past the end of the
	// furthest place that starts at the i-th byte of the parts, 0 for none: the ends come in order, so
	// the last written is the furthest.
	reach := make([]int32, len(index.prefix))
	for end, s := range index.prefix {
		if length := longest[s]; length > 0 {
			reach[end+1-int(length)] = int32(end + 1)
		}
	}
	at := func(i int) int { // where in text the i-th byte of the parts is
		if i < len(first) {
			return parts[0].start + i
		}
		return parts[1].start + i - len(first)
	}
	for start, end := range reach {
		if end > 0 {
			emit(valuesSpan{start: at(start), end: at(int(end)-1) + 1})
		}
	}
}

// fittingValues is each of values that a text of n bytes can hold, in order, a value the same as the
// one before it once.
func fittingValues(values []string, n int) iter.Seq[string] {
	return func(yield func(string) bool) {
		previous := ""
		for _, value := range values {
			if value == "" || len(value) > n || value == previous {
				continue
			}
			previous = value
			if !yield(value) {
				return
			}
		}
	}
}

// valueSearchParts is where in a text of n bytes a place of a value length bytes long can be and
// still reach outside long, the long stretch: each part of the text outside it, with the length-1
// bytes of it beside that part, where a place can start inside it and end outside. Two parts that
// meet are one. With no long stretch, it is all of the text. A place that crosses the end of a part
// it does not end lies inside the long stretch, as long is longer than half the text and the value at
// most half.
func valueSearchParts(n int, long valuesSpan, length int) (parts [2]valuesSpan, count int) {
	if long.start == long.end {
		return [2]valuesSpan{{start: 0, end: n}}, 1
	}
	if long.start > 0 {
		parts[0], count = valuesSpan{start: 0, end: min(n, long.start+length-1)}, 1
	}
	if long.end < n {
		right := valuesSpan{start: max(0, long.end-length+1), end: n}
		if count == 1 && parts[0].end >= right.start {
			parts[0].end = n
		} else {
			parts[count], count = right, count+1
		}
	}
	return parts, count
}

// textIndex is the suffix automaton of a text (Blumer et al., 1985): a state for each set of the
// text's substrings that end at the same places in it, and an edge for each byte that carries one
// state's strings on to another's. Reading a string from the first state, an edge a byte, gets
// through if and only if the text holds the string, and ends at the state that has it. A state's
// link leads to the state of the longest suffix of its strings that ends at more places, which is
// shorter, so the links from the state of the text's first i+1 bytes pass through the state of every
// string that ends at its byte i, and only those.
//
// A text of t bytes has at most 2t states and 3t edges; the index is built in one pass over it. While
// it is built, a state's edges are a list. Once it is built, they are laid out again, each state's one
// after another and ordered by their byte (sortEdges), so that reading a value takes a binary search
// a byte, however many different bytes follow a state's strings, and an index of a short text, such
// as the little a line holds besides a write, takes little, however many values are read through it.
type textIndex struct {
	length    []int32 // the length of each state's longest string
	link      []int32 // each state's link; -1 for the first state, the empty string's
	firstEdge []int32 // the first of each state's edges, -1 for none
	edgeByte  []byte
	edgeTo    []int32
	edgeNext  []int32 // the next edge of the same state, -1 for none
	prefix    []int32 // prefix[i] is the state of the text's first i+1 bytes
	// The edges once the index is built (sortEdges): state s's are sortedByte and sortedTo from
	// edgeStart[s] up to edgeStart[s+1], ordered by byte.
	edgeStart  []int32
	sortedByte []byte
	sortedTo   []int32
}

// newTextIndex is the textIndex of first followed by second.
func newTextIndex(first, second string) *textIndex {
	t := len(first) + len(second)
	x := &textIndex{
		length:    make([]int32, 0, 2*t+1),
		link:      make([]int32, 0, 2*t+1),
		firstEdge: make([]int32, 0, 2*t+1),
		edgeByte:  make([]byte, 0, 3*t),
		edgeTo:    make([]int32, 0, 3*t),
		edgeNext:  make([]int32, 0, 3*t),
		prefix:    make([]int32, 0, t),
	}
	whole := x.addState(0, -1)
	for _, part := range [2]string{first, second} {
		for i := 0; i < len(part); i++ {
			whole = x.extend(whole, part[i])
			x.prefix = append(x.prefix, whole)
		}
	}
	x.sortEdges()
	return x
}

// sortEdges lays the edges out for read: each state's one after another, ordered by their byte. It
// takes time linear in the states and edges: the edges are put in the order of their bytes first,
// then each into the next free place of its state's run.
func (x *textIndex) sortEdges() {
	states, edges := len(x.length), len(x.edgeByte)
	source := make([]int32, edges) // the state each edge leaves
	x.edgeStart = make([]int32, states+1)
	for s := 0; s < states; s++ {
		for e := x.firstEdge[s]; e >= 0; e = x.edgeNext[e] {
			source[e] = int32(s)
			x.edgeStart[s+1]++
		}
	}
	for s := 0; s < states; s++ {
		x.edgeStart[s+1] += x.edgeStart[s]
	}
	var byByte [257]int32 // byByte[b+1]: the edges by byte b; then those by a byte below b+1
	for _, b := range x.edgeByte {
		byByte[int(b)+1]++
	}
	for b := 1; b < len(byByte); b++ {
		byByte[b] += byByte[b-1]
	}
	ordered := make([]int32, edges) // the edges in the order of their bytes
	for e, b := range x.edgeByte {
		ordered[byByte[b]] = int32(e)
		byByte[b]++
	}
	free := slices.Clone(x.edgeStart[:states])
	x.sortedByte, x.sortedTo = make([]byte, edges), make([]int32, edges)
	for _, e := range ordered {
		s := source[e]
		x.sortedByte[free[s]], x.sortedTo[free[s]] = x.edgeByte[e], x.edgeTo[e]
		free[s]++
	}
}

// extend adds byte b to the end of the text so far, whose state is whole, and returns the state of
// the text with b.
func (x *textIndex) extend(whole int32, b byte) int32 {
	next := x.addState(x.length[whole]+1, 0)
	// Each suffix of the text so far that b has not followed yet now does, into the new text's state.
	p := whole
	for p >= 0 && x.edge(p, b) < 0 {
		x.addEdge(p, b, next)
		p = x.link[p]
	}
	if p < 0 {
		return next // no suffix of the new text but the empty one occurred before: linked to the first state
	}
	q := x.edgeTo[x.edge(p, b)]
	if x.length[q] == x.length[p]+1 {
		x.link[next] = q
		return next
	}
	// The strings of q up to p's longest followed by b now end at the new last byte too, and q's longer
	// ones do not: they move to a state of their own, with q's edges, between q and its link.
	split := x.addState(x.length[p]+1, x.link[q])
	for e := x.firstEdge[q]; e >= 0; e = x.edgeNext[e] {
		x.addEdge(split, x.edgeByte[e], x.edgeTo[e])
	}
	for ; p >= 0; p = x.link[p] {
		e := x.edge(p, b)
		if x.edgeTo[e] != q {
			break
		}
		x.edgeTo[e] = split
	}
	x.link[q], x.link[next] = split, split
	return next
}

func (x *textIndex) addState(length, link int32) int32 {
	x.length = append(x.length, length)
	x.link = append(x.link, link)
	x.firstEdge = append(x.firstEdge, -1)
	return int32(len(x.length) - 1)
}

func (x *textIndex) addEdge(s int32, b byte, to int32) {
	x.edgeByte = append(x.edgeByte, b)
	x.edgeTo = append(x.edgeTo, to)
	x.edgeNext = append(x.edgeNext, x.firstEdge[s])
	x.firstEdge[s] = int32(len(x.edgeByte) - 1)
}

// edge is state s's edge by byte b, or -1 when s has none.
func (x *textIndex) edge(s int32, b byte) int32 {
	e := x.firstEdge[s]
	for e >= 0 && x.edgeByte[e] != b {
		e = x.edgeNext[e]
	}
	return e
}

// read is the state of value, and false when the text does not hold it: the reading stops at the
// first byte of value the text does not follow the bytes before it with. Each byte is found by a
// binary search of the state's sorted edges (sortEdges).
func (x *textIndex) read(value string) (int32, bool) {
	s := int32(0)
	for i := 0; i < len(value); i++ {
		b := value[i]
		lo, hi := x.edgeStart[s], x.edgeStart[s+1]
		for lo < hi {
			if mid := int32(uint32(lo+hi) >> 1); x.sortedByte[mid] < b {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo == x.edgeStart[s+1] || x.sortedByte[lo] != b {
			return 0, false
		}
		s = x.sortedTo[lo]
	}
	return s, true
}

// passDownLinks raises each state's longest to the largest of its own and those of the states its
// links lead to. The states are taken in the order of their length, so each comes after its link.
func (x *textIndex) passDownLinks(longest []int32) {
	count := make([]int32, len(x.prefix)+2) // count[l+1]: the states of length l; then those shorter than l+1
	for _, length := range x.length {
		count[length+1]++
	}
	for l := 1; l < len(count); l++ {
		count[l] += count[l-1]
	}
	order := make([]int32, len(x.length))
	for s, length := range x.length {
		order[count[length]] = int32(s)
		count[length]++
	}
	for _, s := range order {
		if link := x.link[s]; link >= 0 {
			longest[s] = max(longest[s], longest[link])
		}
	}
}

// stretchWriter writes text with the stretches added to it, in the order they start, each replaced
// with [REDACTED:<n>]: a stretch that overlaps the one before joins it, and one that only touches it
// keeps a marker of its own.
type stretchWriter struct {
	text    string
	out     strings.Builder
	kept    int
	current valuesSpan
	open    bool
}

func (w *stretchWriter) add(span valuesSpan) {
	switch {
	case !w.open:
		w.current, w.open = span, true
	case span.start < w.current.end:
		w.current.end = max(w.current.end, span.end)
	default:
		w.write(w.current)
		w.current = span
	}
}

func (w *stretchWriter) write(span valuesSpan) {
	if w.kept == 0 {
		w.out.Grow(len(w.text))
	}
	w.out.WriteString(w.text[w.kept:span.start])
	w.out.WriteString(OpaqueBodyForLog(span.end - span.start))
	w.kept = span.end
}

// result is the text with every stretch added replaced, the text itself when none was.
func (w *stretchWriter) result() string {
	if !w.open {
		return w.text
	}
	w.write(w.current)
	w.out.WriteString(w.text[w.kept:])
	return w.out.String()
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
	want, h := forwardHashes(value, text[:m], point)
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

// forwardHashes is longValueStretchAt's hash of a and of b, two strings of one length, at point: each
// byte times point to the power of how many bytes follow it. Each string is taken in two halves, the
// first half's hash then shifted past the second's, so four chains of products run side by side.
func forwardHashes(a, b string, point uint64) (uint64, uint64) {
	half := len(a) / 2
	var a1, a2, b1, b2 uint64
	for i := 0; i < half; i++ {
		a1 = rollingHashAdd(rollingHashMultiply(a1, point), uint64(a[i]))
		a2 = rollingHashAdd(rollingHashMultiply(a2, point), uint64(a[half+i]))
		b1 = rollingHashAdd(rollingHashMultiply(b1, point), uint64(b[i]))
		b2 = rollingHashAdd(rollingHashMultiply(b2, point), uint64(b[half+i]))
	}
	if second := len(a) - half; second > half { // an odd length: the second half has one byte more
		a2 = rollingHashAdd(rollingHashMultiply(a2, point), uint64(a[len(a)-1]))
		b2 = rollingHashAdd(rollingHashMultiply(b2, point), uint64(b[len(b)-1]))
	}
	shift := rollingHashPower(point, len(a)-half)
	return rollingHashAdd(rollingHashMultiply(a1, shift), a2), rollingHashAdd(rollingHashMultiply(b1, shift), b2)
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
// holds a map: the automaton takes 13 bytes a node (automatonNodeBytes), and has at most one node for
// each byte of the values. Node numbers are int32; newValuesAutomaton refuses a set too long for them.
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
