package rpcInterfaceMessages

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"math/rand/v2"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// redactSignedBytesOneValueAtATime is RestMessage.RedactSignedBytes as it was before MAG-6270: an
// opaque body's whole and its pieces (redactOpaqueBodyOnePieceAtATime), then each value, longest
// first, in each of its forms, searched for and replaced in turn. The tests hold the one-pass
// redaction to it.
func redactSignedBytesOneValueAtATime(rm *RestMessage, text string) string {
	if !rm.CarriesSignedBytes() || text == "" {
		return text
	}
	if RESTBodyIsOpaque(RESTContentType(rm.GetHeaders()), rm.Msg) {
		text = redactOpaqueBodyOnePieceAtATime(text, rm.Msg)
	}
	values := restRequestSignedValues(rm.Msg)
	sort.Slice(values, func(i, j int) bool { return len(values[i]) > len(values[j]) })
	for _, value := range values {
		for _, written := range []string{value, strings.ReplaceAll(value, "/", `\/`), url.QueryEscape(value)} {
			if strings.Contains(text, written) {
				text = strings.ReplaceAll(text, written, "[REDACTED:"+strconv.Itoa(len(written))+"]")
			}
		}
	}
	return RedactRESTSignedBytes(text)
}

// redactOpaqueBodyOnePieceAtATime is RedactOpaqueBody as it was before MAG-6270: the body whole, then
// each of its pieces (opaqueBodyPiecesLongestFirst), searched for and replaced in turn.
func redactOpaqueBodyOnePieceAtATime(text string, body []byte) string {
	if len(body) == 0 || text == "" {
		return text
	}
	if whole := string(body); strings.Contains(text, whole) {
		text = strings.ReplaceAll(text, whole, OpaqueBodyForLog(len(whole)))
	}
	for _, piece := range opaqueBodyPiecesLongestFirst(body) {
		if strings.Contains(text, piece) {
			text = strings.ReplaceAll(text, piece, OpaqueBodyForLog(len(piece)))
		}
	}
	return text
}

// opaqueBodyPiecesLongestFirst is opaqueBodyPieces as it was before MAG-6270: every run of body that
// reads as text, longest first, a piece that repeats as often as it does.
func opaqueBodyPiecesLongestFirst(body []byte) []string {
	var pieces []string
	start := -1
	end := func(at int) {
		if start >= 0 && utf8.RuneCount(body[start:at]) >= restSignedValueMinLength {
			pieces = append(pieces, string(body[start:at]))
		}
		start = -1
	}
	for at := 0; at < len(body); {
		r, size := utf8.DecodeRune(body[at:])
		if (r == utf8.RuneError && size == 1) || r < 0x20 || r == 0x7f {
			end(at)
		} else if start < 0 {
			start = at
		}
		at += size
	}
	end(len(body))
	sort.Slice(pieces, func(i, j int) bool { return len(pieces[i]) > len(pieces[j]) })
	return pieces
}

// oldOpaquePatterns is what the old opaque redaction searched a text for: the body whole and its
// pieces.
func oldOpaquePatterns(body []byte) []string {
	return append([]string{string(body)}, opaqueBodyPiecesLongestFirst(body)...)
}

// oldValueForms is what the old value redaction searched a text for: each value as it is,
// JSON-escaped and form-encoded.
func oldValueForms(values []string) []string {
	var forms []string
	for _, value := range values {
		forms = append(forms, value, strings.ReplaceAll(value, "/", `\/`), url.QueryEscape(value))
	}
	return forms
}

// occurrenceUnion is every stretch of text the values cover, found by trying each value at each byte:
// the places they occur, those that overlap joined, those that only touch kept apart. It is what
// valuesAutomaton.spans must find.
func occurrenceUnion(text string, values []string) []valuesSpan {
	var occurrences []valuesSpan
	for _, value := range values {
		if value == "" {
			continue
		}
		for from := 0; ; {
			at := strings.Index(text[from:], value)
			if at < 0 {
				break
			}
			occurrences = append(occurrences, valuesSpan{from + at, from + at + len(value)})
			from += at + 1
		}
	}
	sort.Slice(occurrences, func(i, j int) bool {
		if occurrences[i].start != occurrences[j].start {
			return occurrences[i].start < occurrences[j].start
		}
		return occurrences[i].end > occurrences[j].end
	})
	var union []valuesSpan
	for _, occurrence := range occurrences {
		if last := len(union) - 1; last >= 0 && occurrence.start < union[last].end {
			union[last].end = max(union[last].end, occurrence.end)
			continue
		}
		union = append(union, occurrence)
	}
	return union
}

// sameAsUnion reports whether the old redaction takes out exactly the stretches the opaque patterns
// and the values cover in text, so that it and the one pass give the same line. The old redaction
// replaced the opaque patterns first, longest first, then the values, so it took out every place one
// occurs when the places nest or stand apart, and a value occurs only apart from every other place or
// inside one of the opaque patterns. Where two places cross, or a value holds or overlaps another
// value or a piece, the first one replaced broke the other, which the one pass takes out whole.
func sameAsUnion(text string, opaque, values []string) bool {
	isOpaque := map[string]bool{}
	for _, value := range values {
		isOpaque[value] = false
	}
	for _, pattern := range opaque {
		isOpaque[pattern] = true
	}
	type occurrence struct {
		start, end int
		opaque     bool
	}
	var occurrences []occurrence
	for pattern, opaque := range isOpaque {
		if pattern == "" {
			continue
		}
		for from := 0; ; {
			at := strings.Index(text[from:], pattern)
			if at < 0 {
				break
			}
			occurrences = append(occurrences, occurrence{from + at, from + at + len(pattern), opaque})
			from += at + 1
		}
	}
	sort.Slice(occurrences, func(i, j int) bool {
		a, b := occurrences[i], occurrences[j]
		if a.start != b.start {
			return a.start < b.start
		}
		if a.end != b.end {
			return a.end > b.end
		}
		return a.opaque && !b.opaque
	})
	// The places that hold the next one, innermost last, and whether each lies in an opaque pattern's.
	type enclosing struct {
		end      int
		inOpaque bool
	}
	var stack []enclosing
	for _, o := range occurrences {
		for len(stack) > 0 && stack[len(stack)-1].end <= o.start {
			stack = stack[:len(stack)-1]
		}
		inOpaque := o.opaque
		if n := len(stack); n > 0 {
			if stack[n-1].end < o.end || !stack[n-1].inOpaque {
				return false
			}
			inOpaque = true
		}
		stack = append(stack, enclosing{o.end, inOpaque})
	}
	return true
}

// canMeetAMarker reports whether value could be read in a [REDACTED:<n>] marker, or across one and
// the text beside it: only then can a redaction's own marker make or break a match, which neither
// redaction is about. A piece needs no digit, so the marker's word alone is one.
func canMeetAMarker(value string) bool {
	return strings.ContainsAny(value, "[]:") || strings.Contains(OpaqueBodyForLog(0), value) ||
		strings.Trim(value, "0123456789") == ""
}

// requireLostWhatTheOldLost holds a one-pass line, got, to the old redaction's, want, of the same
// text: (a) every opaque pattern or value form the old line lost, the new one lost too, and (b) where
// the old redaction took out exactly what the patterns cover (sameAsUnion), both lines are the same.
func requireLostWhatTheOldLost(t testing.TB, got, want, text string, opaque, values []string, msgAndArgs ...any) {
	t.Helper()
	markerFree := true
	for _, pattern := range append(append([]string(nil), opaque...), values...) {
		if canMeetAMarker(pattern) {
			markerFree = false
			continue
		}
		if !strings.Contains(want, pattern) {
			require.NotContains(t, got, pattern, msgAndArgs...)
		}
	}
	if markerFree && sameAsUnion(text, opaque, values) {
		require.Equal(t, want, got, msgAndArgs...)
	}
}

// requireLosesWhatOneValueAtATimeLost holds write.RedactSignedBytes to the redaction before MAG-6270
// (requireLostWhatTheOldLost).
func requireLosesWhatOneValueAtATimeLost(t testing.TB, write *RestMessage, text string, msgAndArgs ...any) {
	t.Helper()
	var opaque []string
	if RESTBodyIsOpaque(RESTContentType(write.GetHeaders()), write.Msg) {
		opaque = oldOpaquePatterns(write.Msg)
	}
	requireLostWhatTheOldLost(t, write.RedactSignedBytes(text), redactSignedBytesOneValueAtATime(write, text), text,
		opaque, oldValueForms(restRequestSignedValues(write.Msg)), msgAndArgs...)
}

// requireOpaqueLosesWhatOnePieceAtATimeLost holds RedactOpaqueBody to the opaque redaction before
// MAG-6270 (requireLostWhatTheOldLost).
func requireOpaqueLosesWhatOnePieceAtATimeLost(t testing.TB, body []byte, text string, msgAndArgs ...any) {
	t.Helper()
	got, want := RedactOpaqueBody(text, body), redactOpaqueBodyOnePieceAtATime(text, body)
	if len(body) == 0 {
		require.Equal(t, want, got, msgAndArgs...)
		return
	}
	requireLostWhatTheOldLost(t, got, want, text, oldOpaquePatterns(body), nil, msgAndArgs...)
}

// One value inside another, two that overlap, two that only touch, a value beside text that starts
// as it does, the same value twice: each place a value is goes, and nothing else does.
func TestRedactValues(t *testing.T) {
	long := strings.Repeat("A", 300)
	for _, c := range []struct {
		name, text, want string
		values           []string
	}{
		{"no value in the text", "nothing to see", "nothing to see", []string{"abcdefg1"}},
		{"a value inside another", "x abcdefgh12 y", "x [REDACTED:10] y", []string{"abcdefgh12", "cdefgh12"}},
		{"two values that overlap go under one marker", "<AAAA1111BBBB>", "<[REDACTED:12]>", []string{"AAAA1111", "1111BBBB"}},
		{"two values that only touch keep a marker each", "AAAA11111111BBBB", "[REDACTED:8][REDACTED:8]", []string{"AAAA1111", "1111BBBB"}},
		{"a value beside text that starts as it does", long + "B " + long + "1", long + "B [REDACTED:301]", []string{long + "1"}},
		{"the same value twice", "abcdefg1 abcdefg1", "[REDACTED:8] [REDACTED:8]", []string{"abcdefg1", "abcdefg1"}},
		{"a value that repeats inside itself", "abababab1abababab1", "[REDACTED:18]", []string{"abababab1abababab1", "abababab1"}},
		{"an empty value is no value", "text", "text", []string{""}},
		{"a value longer than half the text", "x abcdefgh12 y", "x [REDACTED:10] y", []string{"abcdefgh12"}},
		{"a value longer than half the text, not in it", "x abcdefgh12 y", "x abcdefgh12 y", []string{"abcdefgh13"}},
		{"a long value at two places that overlap", "-ab1ab1ab1-", "-[REDACTED:9]-", []string{"ab1ab1"}},
		{"a long value and a short one that overlap", "AAAA1111BBBB", "[REDACTED:12]", []string{"AAAA1111B", "BBB"}},
		{"a long value and a short one that only touch", "AAAA1111BBBB", "[REDACTED:8][REDACTED:4]", []string{"AAAA1111", "BBBB"}},
		{"a long value joins two short ones that only touch", "xAAAABBBBy", "x[REDACTED:8]y", []string{"AAAA", "BBBB", "AABBBB"}},
		{"a long value with a short one outside it", "AAAA1111BBBB xy", "[REDACTED:12] [REDACTED:2]", []string{"AAAA1111BBBB", "xy"}},
		{"a short value that starts in the long stretch and ends past it", "xAAAA1111BBy", "x[REDACTED:11]", []string{"AAAA1111B", "BBy"}},
		{"a short value that starts before the long stretch and ends in it", "xyAAAA1111BB", "[REDACTED:12]", []string{"AAAA1111BB", "xyA"}},
		{"a short value inside the long stretch only", "AAAA1111BBBB", "[REDACTED:12]", []string{"AAAA1111BBBB", "1111"}},
		// The parts searched are "xyAA" and "BBzw"; "AAB" reads only across where they join.
		{"a short value only across where the parts searched join", "xyAAAA1111BBBBzw", "xy[REDACTED:12]zw", []string{"AAAA1111BBBB", "AAB"}},
		{"short values on both sides of the long stretch", "xyAAAA1111BBBBzw", "[REDACTED:16]", []string{"AAAA1111BBBB", "yA", "Bz", "xy", "zw"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, redactValues(c.text, c.values))
			for _, search := range []valuesSearch{searchByTextIndex, searchByAutomaton} {
				require.Equal(t, c.want, redactValuesBy(c.text, slices.Clone(c.values), search), "search %d", search)
			}
		})
	}
}

// redactValues reads the caller's values and leaves them as they were: their order, and the ones
// that cannot be in the text.
func TestRedactValues_LeavesTheValuesAsTheyWere(t *testing.T) {
	values := []string{"zz-too-long-for-the-text", "bbbb1111", "", "aaaa1111", "bbbb1111"}
	before := slices.Clone(values)
	require.Equal(t, "[REDACTED:8] [REDACTED:8]", redactValues("aaaa1111 bbbb1111", values))
	require.Equal(t, before, values)
}

// unionRedacted is text with each stretch of occurrenceUnion replaced by its marker: what
// redactValues must return.
func unionRedacted(text string, values []string) string {
	var out strings.Builder
	kept := 0
	for _, span := range occurrenceUnion(text, values) {
		out.WriteString(text[kept:span.start])
		out.WriteString(OpaqueBodyForLog(span.end - span.start))
		kept = span.end
	}
	out.WriteString(text[kept:])
	return out.String()
}

// redactValues takes out exactly the stretches that trying every value at every byte finds, values
// longer than half the text (longValueStretch) and shorter ones (valuesAutomaton) together. Texts
// that repeat a short run make a long value occur at places that overlap.
func TestRedactValues_TakesOutTheUnionOfEveryOccurrence(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 4))
	long := 0
	for tc := 0; tc < 5000; tc++ {
		alphabet := []string{"ab", "ab1", "ab1/+="}[tc%3]
		var text string
		if tc%4 == 0 {
			text = strings.Repeat(randomString(r, alphabet, 1+r.IntN(4)), 1+r.IntN(40))
		} else {
			text = randomString(r, alphabet, r.IntN(120))
		}
		values := make([]string, 1+r.IntN(6))
		for i := range values {
			if len(text) > 0 && r.IntN(2) == 0 { // a piece of the text, often more than half of it
				start := r.IntN(len(text))
				values[i] = text[start : start+1+r.IntN(len(text)-start)]
			} else {
				values[i] = randomString(r, alphabet, 1+r.IntN(12))
			}
			if 2*len(values[i]) > len(text) && len(values[i]) <= len(text) {
				long++
			}
		}
		want := unionRedacted(text, values)
		require.Equal(t, want, redactValues(text, values), "tc #%d, values %q, text %q", tc, values, text)
		for _, search := range []valuesSearch{searchByTextIndex, searchByAutomaton} {
			require.Equal(t, want, redactValuesBy(text, values, search), "tc #%d, search %d, values %q, text %q", tc, search, values, text)
		}
	}
	require.Greater(t, long, 1000, "setup: many values are longer than half the text")
}

// longValueStretch finds the one stretch a value longer than half the text covers, or none, as
// trying it at every byte does.
func TestLongValueStretch(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 5))
	for tc := 0; tc < 5000; tc++ {
		text := randomString(r, []string{"a", "ab", "ab1"}[tc%3], 1+r.IntN(80))
		if tc%2 == 0 {
			text = strings.Repeat(text[:1+r.IntN(min(len(text), 3))], 1+r.IntN(30))
		}
		// More than half the text, from anywhere in it, so windows after its last place can share its
		// hash; now and then with its last byte changed, so it may not be in the text at all.
		length := len(text)/2 + 1 + r.IntN((len(text)+1)/2)
		start := r.IntN(len(text) - length + 1)
		value := text[start : start+length]
		if r.IntN(3) == 0 {
			value = value[:len(value)-1] + "b"
		}
		want := occurrenceUnion(text, []string{value})
		// Points 0 and 1 make windows that do not hold value share its hash (its last byte, the sum of
		// its bytes), which the search must tell apart, the last hit included.
		for _, point := range []uint64{r.Uint64N(rollingHashPrime), 0, 1} {
			got, ok := longValueStretchAt(text, value, point)
			if len(want) == 0 {
				require.False(t, ok, "tc #%d, point %d, value %q, text %q", tc, point, value, text)
				continue
			}
			require.True(t, ok, "tc #%d, point %d, value %q, text %q", tc, point, value, text)
			require.Equal(t, want, []valuesSpan{got}, "tc #%d, point %d, value %q, text %q", tc, point, value, text)
		}
	}
}

// The rolling hash's arithmetic modulo 2^61-1 agrees with math/big, the largest residues included.
func TestRollingHashArithmetic(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 6))
	prime := new(big.Int).SetUint64(rollingHashPrime)
	edges := []uint64{0, 1, 2, rollingHashPrime - 2, rollingHashPrime - 1, 1 << 60, 1<<61 - 2}
	for tc := 0; tc < 20000; tc++ {
		a, b := r.Uint64N(rollingHashPrime), r.Uint64N(rollingHashPrime)
		if tc < len(edges)*len(edges) {
			a, b = edges[tc/len(edges)], edges[tc%len(edges)]
		}
		x, y := new(big.Int).SetUint64(a), new(big.Int).SetUint64(b)
		product := new(big.Int).Mod(new(big.Int).Mul(x, y), prime).Uint64()
		sum := new(big.Int).Mod(new(big.Int).Add(x, y), prime).Uint64()
		difference := new(big.Int).Mod(new(big.Int).Sub(x, y), prime).Uint64()
		require.Equal(t, product, rollingHashMultiply(a, b), "%d * %d", a, b)
		require.Equal(t, sum, rollingHashAdd(a, b), "%d + %d", a, b)
		require.Equal(t, difference, rollingHashSubtract(a, b), "%d - %d", a, b)
		text := randomString(r, "ab1\x00\xff", r.IntN(40))
		var oneChain uint64
		for i := 0; i < len(text); i++ {
			oneChain = rollingHashAdd(rollingHashMultiply(oneChain, a), uint64(text[i]))
		}
		first, second := forwardHashes(text, text, a)
		require.Equal(t, []uint64{oneChain, oneChain}, []uint64{first, second}, "the hash of %q at %d in halves", text, a)
		exponent := r.IntN(1 << 20)
		power := new(big.Int).Exp(x, big.NewInt(int64(exponent)), prime).Uint64()
		require.Equal(t, power, rollingHashPower(a, exponent), "%d ^ %d", a, exponent)
	}
}

// The automaton finds, in one pass, exactly the stretches that trying every value at every byte
// finds. A small alphabet makes values overlap, nest and share prefixes and suffixes often.
func TestValuesAutomaton_SpansAreTheUnionOfEveryOccurrence(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 1))
	for tc := 0; tc < 3000; tc++ {
		alphabet := []string{"ab", "ab1", "ab1/+="}[tc%3]
		values := make([]string, 1+r.IntN(8))
		for i := range values {
			values[i] = randomString(r, alphabet, 1+r.IntN(10))
		}
		text := randomString(r, alphabet, r.IntN(200))
		automaton, ok := newValuesAutomaton(values)
		require.True(t, ok)
		var spans []valuesSpan
		automaton.spans(text, func(span valuesSpan) { spans = append(spans, span) })
		require.Equal(t, occurrenceUnion(text, values), spans, "tc #%d, values %q, text %q", tc, values, text)
	}
}

// The cheaper search keeps less: the index of a little text around a write's many short pieces, the
// automaton of a few values in a long text, the index on a tie, and never an index of a text longer
// than maxTextIndexLength, however many values there are.
func TestCheaperValuesSearch(t *testing.T) {
	const pieces = 466034 * 8 // a 4 MiB body of distinct 8-byte pieces
	require.Equal(t, searchByTextIndex, cheaperValuesSearch(1100, pieces), "an echo after a 1 KiB message")
	require.Equal(t, searchByAutomaton, cheaperValuesSearch(2<<20, 2<<20), "two values each just under half a 2 MiB text")
	tie := int(textIndexBytes(13*100-1) / automatonNodeBytes)
	require.Equal(t, int64(automatonNodeBytes*tie), textIndexBytes(13*100-1), "setup: an exact tie")
	require.Equal(t, searchByTextIndex, cheaperValuesSearch(13*100-1, tie))
	require.Equal(t, searchByAutomaton, cheaperValuesSearch(13*100-1, tie-1))
	require.Equal(t, searchByTextIndex, cheaperValuesSearch(maxTextIndexLength, 1<<30), "a text of the index's length")
	require.Equal(t, searchByAutomaton, cheaperValuesSearch(maxTextIndexLength+1, 1<<30), "a text one byte longer")
	require.Equal(t, searchByAutomaton, cheaperValuesSearch(1<<20, 18<<20), "a 1 MiB node reply beside a write's 18 MiB of value forms")
}

// The text index of two strings one after the other reads exactly the strings their join holds, its
// prefix states are those the prefixes read to, and, its longest passed down the links, it has the
// longest value that ends at each byte. It stays within the states and edges textIndexBytes counts.
func TestTextIndex(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 7))
	for tc := 0; tc < 3000; tc++ {
		alphabet := []string{"a", "ab", "ab1"}[tc%3]
		first, second := randomString(r, alphabet, r.IntN(40)), randomString(r, alphabet, r.IntN(40))
		if tc%4 == 0 {
			first = strings.Repeat(randomString(r, alphabet, 1+r.IntN(3)), r.IntN(20))
		}
		text := first + second
		index := newTextIndex(first, second)
		require.LessOrEqual(t, len(index.length), 2*len(text)+1, "states, tc #%d, text %q", tc, text)
		require.LessOrEqual(t, len(index.edgeByte), 3*len(text), "edges, tc #%d, text %q", tc, text)
		require.Len(t, index.prefix, len(text))
		// Each state's sorted edges are its listed ones, ordered by byte.
		for s := range index.length {
			var listed []string
			for e := index.firstEdge[s]; e >= 0; e = index.edgeNext[e] {
				listed = append(listed, fmt.Sprintf("%02x>%d", index.edgeByte[e], index.edgeTo[e]))
			}
			slices.Sort(listed)
			var sorted []string
			for i := index.edgeStart[s]; i < index.edgeStart[s+1]; i++ {
				sorted = append(sorted, fmt.Sprintf("%02x>%d", index.sortedByte[i], index.sortedTo[i]))
				if i > index.edgeStart[s] {
					require.Less(t, index.sortedByte[i-1], index.sortedByte[i], "tc #%d, state %d", tc, s)
				}
			}
			require.Equal(t, listed, sorted, "tc #%d, state %d, text %q", tc, s, text)
		}
		for i := range text {
			s, ok := index.read(text[:i+1])
			require.True(t, ok)
			require.Equal(t, index.prefix[i], s, "tc #%d, prefix %q", tc, text[:i+1])
		}
		for range 50 {
			value := randomString(r, alphabet+"2", 1+r.IntN(8))
			_, ok := index.read(value)
			require.Equal(t, strings.Contains(text, value), ok, "tc #%d, value %q, text %q", tc, value, text)
		}

		values := make([]string, 1+r.IntN(6))
		longest := make([]int32, len(index.length))
		for i := range values {
			values[i] = randomString(r, alphabet, 1+r.IntN(6))
			if s, ok := index.read(values[i]); ok {
				longest[s] = max(longest[s], int32(len(values[i])))
			}
		}
		index.passDownLinks(longest)
		for end := range text {
			want := int32(0)
			for _, value := range values {
				if strings.HasSuffix(text[:end+1], value) {
					want = max(want, int32(len(value)))
				}
			}
			require.Equal(t, want, longest[index.prefix[end]], "tc #%d, end %d, values %q, text %q", tc, end, values, text)
		}
	}
}

// Random writes and node replies that echo them: in each case the one-pass redaction takes out every
// form of a value the old one took out, and gives the same line wherever no two values overlap.
func TestRestMessage_RedactSignedBytes_LosesWhatOneValueAtATimeLost(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 2))
	const base64Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="
	equal := 0
	for tc := 0; tc < 4000; tc++ {
		alphabet := base64Alphabet
		if tc%2 == 1 {
			alphabet = "ab1/+=" // values overlap and nest
		}
		values := make([]string, 1+r.IntN(10))
		for i := range values {
			switch kind := r.IntN(4); {
			case i > 0 && kind == 0: // a value inside another
				other := values[r.IntN(i)]
				start := r.IntN(len(other) - 7)
				values[i] = other[start : start+8+r.IntN(len(other)-start-7)]
			case i > 0 && kind == 1: // a value that starts as another does
				other := values[r.IntN(i)]
				values[i] = other[:r.IntN(len(other))] + randomString(r, alphabet, 8)
			default:
				values[i] = randomString(r, alphabet, 8+r.IntN(30))
			}
		}
		var body string
		if tc%5 == 0 {
			form := url.Values{"tx": values, "mode": {"sync"}}
			body = form.Encode()
		} else {
			encoded, err := json.Marshal(map[string]any{"tx": values, "mode": "BROADCAST_MODE_SYNC"})
			require.NoError(t, err)
			body = string(encoded)
		}
		var text strings.Builder
		for piece := 0; piece < 1+r.IntN(12); piece++ {
			value := values[r.IntN(len(values))]
			switch r.IntN(5) {
			case 0:
				text.WriteString(value)
			case 1:
				text.WriteString(strings.ReplaceAll(value, "/", `\/`))
			case 2:
				text.WriteString(url.QueryEscape(value))
			case 3: // the start of a value, and no more
				text.WriteString(value[:r.IntN(len(value))])
			default:
				text.WriteString(randomString(r, alphabet+`{}":, `, r.IntN(20)))
			}
		}
		write := &RestMessage{Msg: []byte(body), IsWrite: true}
		requireLosesWhatOneValueAtATimeLost(t, write, text.String(), "tc #%d, body %q, text %q", tc, body, text.String())
		if write.RedactSignedBytes(text.String()) == redactSignedBytesOneValueAtATime(write, text.String()) {
			equal++
		}
	}
	require.Greater(t, equal, 1000, "setup: most cases have no overlap, so the lines are compared whole")
}

// Each way of searching for the shorter values takes out exactly the stretches that trying every value
// at every byte finds. values is split at each \x01.
func FuzzRedactValues_EachWayTakesOutTheUnion(f *testing.F) {
	f.Add("xyAAAA1111BBBBzw", "AAAA1111BBBB\x01AAB\x01yA\x01zw")
	f.Add("xAAAA1111BBy", "AAAA1111B\x01BBy")
	f.Add("-ab1ab1ab1-", "ab1ab1\x01b1a\x01-a")
	f.Add("aaaaaaaaaaaaaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaa\x01a\x01aa\x01aaa")
	f.Fuzz(func(t *testing.T, text, joined string) {
		values := strings.Split(joined, "\x01")
		want := unionRedacted(text, values)
		for _, search := range []valuesSearch{searchCheapest, searchByTextIndex, searchByAutomaton} {
			require.Equal(t, want, redactValuesBy(text, values, search), "search %d, values %q, text %q", search, values, text)
		}
	})
}

func FuzzRestMessage_RedactSignedBytes(f *testing.F) {
	const stellar = "AAAAAgAAAAB+Ecs01jX14asC/Ny4i1BzFqC/aIuGqTlhTbS1"
	f.Add(`{"tx_bytes":"CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K"}`, `{"message":"invalid tx CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K"}`)
	f.Add(`{"tx":"`+stellar+`"}`, `{"echo":"`+strings.ReplaceAll(stellar, "/", `\/`)+`"}`)
	f.Add("tx="+url.QueryEscape(stellar), "tx="+url.QueryEscape(stellar)+" "+stellar)
	f.Add(`{"a":"AAAA1111","b":"1111BBBB"}`, "AAAA1111BBBB AAAA11111111BBBB")
	f.Add(`{"a":"abcdefgh12","b":"cdefgh12"}`, "abcdefgh12 cdefgh1 cdefgh12")
	f.Fuzz(func(t *testing.T, body, text string) {
		requireLosesWhatOneValueAtATimeLost(t, &RestMessage{Msg: []byte(body), IsWrite: true}, text)
	})
}

// An opaque body's whole and its pieces go in one pass. A piece inside the whole goes with it, under
// the whole's marker; the pieces of a body made valid UTF-8 go each under a marker of its own, two
// that only touch included; a piece the body repeats is taken out wherever the text holds it.
func TestRedactOpaqueBody(t *testing.T) {
	body := []byte("AAAAAAAA\x00BBBBBBBB\xffAAAAAAAA\x00ab")
	require.Equal(t, "x [REDACTED:29] y", RedactOpaqueBody("x "+string(body)+" y", body))
	stripped := strings.ToValidUTF8(string(body), "")
	require.Equal(t, "[REDACTED:8]\x00[REDACTED:8][REDACTED:8]\x00ab", RedactOpaqueBody(stripped, body))

	repeats := []byte(strings.Repeat("AAAAAAAA\x00", 3))
	echo := `"` + strings.Repeat(`AAAAAAAA\u0000`, 3) + `"`
	require.Equal(t, `"`+strings.Repeat(`[REDACTED:8]\u0000`, 3)+`"`, RedactOpaqueBody(echo, repeats))
	require.Equal(t, "no piece here", RedactOpaqueBody("no piece here", repeats))

	// A piece that reads as the marker's word: the body and its pieces go in the same pass, so no
	// piece is read in the body's own marker. The old redaction wrote the marker first, then found
	// the piece in it.
	word := []byte("\x01REDACTED\x02")
	require.Equal(t, "x [REDACTED:10] y", RedactOpaqueBody("x "+string(word)+" y", word))
	require.Equal(t, "x [[REDACTED:8]:10] y", redactOpaqueBodyOnePieceAtATime("x "+string(word)+" y", word), "setup: the old redaction read the piece in the marker")
	write := &RestMessage{Msg: word, IsWrite: true}
	write.Headers = []pairingtypes.Metadata{{Name: "content-type", Value: "application/cbor"}}
	require.Equal(t, "x [REDACTED:10] y", write.RedactSignedBytes("x "+string(word)+" y"))

	// A node that echoes the body whole and a piece of it apart: the piece goes too. A piece whose
	// start ends the body and whose end follows it goes with the body, under one marker.
	pieces := []byte("11112222\x0033334444\x0022223333")
	require.Equal(t, "[REDACTED:26] saw [REDACTED:8]", RedactOpaqueBody(string(pieces)+" saw 33334444", pieces))
	require.Equal(t, "[REDACTED:30]5", RedactOpaqueBody(string(pieces)+"44445", pieces))
	require.Equal(t, "[REDACTED:26]44445", redactOpaqueBodyOnePieceAtATime(string(pieces)+"44445", pieces), "setup: the old redaction kept the piece's end")
}

// In RedactSignedBytes, an opaque body's pieces and the request's values are found in the same pass,
// so where a piece and a value overlap, the stretch both cover goes under one marker. The old
// redaction replaced the piece first, which broke the value, and kept the part of the value the piece
// did not cover.
func TestRestMessage_RedactSignedBytes_APieceAndAValueThatOverlapGoUnderOneMarker(t *testing.T) {
	// A form-shaped body labelled CBOR: its values are 1111bbbbcccc and aaaa1111, its pieces
	// "k=1111bbbbcccc&" and "j=aaaa1111".
	write := &RestMessage{Msg: []byte("k=1111bbbbcccc&\x01j=aaaa1111"), IsWrite: true}
	write.Headers = []pairingtypes.Metadata{{Name: "content-type", Value: "application/cbor"}}
	text := "j=aaaa1111bbbbcccc"
	require.Equal(t, "[REDACTED:18]", write.RedactSignedBytes(text))
	require.Equal(t, "[REDACTED:10]bbbbcccc", redactSignedBytesOneValueAtATime(write, text), "setup: the old redaction kept part of a value")
}

// Random opaque bodies, and replies that hold them whole, made valid UTF-8, JSON-escaped, or in
// pieces: in each case the one pass takes out every pattern the old redaction took out, and gives the
// same line wherever the old one took out exactly what the patterns cover. The same bodies, labelled
// CBOR, go through RedactSignedBytes with whatever values a form parser reads in them.
func TestRedactOpaqueBody_LosesWhatOnePieceAtATimeLost(t *testing.T) {
	r := rand.New(rand.NewPCG(6270, 3))
	const base64Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/="
	separators := []string{"\x00", "\x1f", "\x7f", "\xff", "\xc3", "\n"}
	cbor := []pairingtypes.Metadata{{Name: "content-type", Value: "application/cbor"}}
	equal := 0
	for tc := 0; tc < 4000; tc++ {
		alphabet := []string{base64Alphabet, "ab1", "a\u00e91"}[tc%3]
		var body []byte
		var runs []string
		for segment := 0; segment < 1+r.IntN(10); segment++ {
			run := randomString(r, alphabet, r.IntN(16))
			if len(runs) > 0 && r.IntN(3) == 0 { // a piece the body repeats
				run = runs[r.IntN(len(runs))]
			}
			runs = append(runs, run)
			body = append(body, run...)
			body = append(body, separators[r.IntN(len(separators))]...)
		}
		var text strings.Builder
		for part := 0; part < 1+r.IntN(8); part++ {
			switch run := runs[r.IntN(len(runs))]; r.IntN(6) {
			case 0:
				text.Write(body)
			case 1:
				text.WriteString(strings.ToValidUTF8(string(body), ""))
			case 2:
				escaped, err := json.Marshal(string(body))
				require.NoError(t, err)
				text.Write(escaped)
			case 3:
				text.WriteString(run)
			case 4: // the start of a piece, and no more
				text.WriteString(run[:r.IntN(len(run)+1)])
			default:
				text.WriteString(randomString(r, alphabet+`{}":, `, r.IntN(20)))
			}
		}
		requireOpaqueLosesWhatOnePieceAtATimeLost(t, body, text.String(), "tc #%d, body %q, text %q", tc, body, text.String())
		write := &RestMessage{Msg: body, IsWrite: true}
		write.Headers = cbor
		requireLosesWhatOneValueAtATimeLost(t, write, text.String(), "tc #%d, body %q, text %q", tc, body, text.String())
		if RedactOpaqueBody(text.String(), body) == redactOpaqueBodyOnePieceAtATime(text.String(), body) {
			equal++
		}
	}
	require.Greater(t, equal, 1000, "setup: most lines are compared whole")
}

func FuzzRedactOpaqueBody(f *testing.F) {
	f.Add([]byte("AAAAAAAA\x00BBBBBBBB\xffAAAAAAAA\x00ab"), "x AAAAAAAA\x00BBBBBBBBAAAAAAAA\x00ab y")
	f.Add([]byte(strings.Repeat("AAAAAAAA\x00", 20)), `{"tx":"`+strings.Repeat(`AAAAAAAA\u0000`, 20)+`"}`)
	f.Add([]byte("k=1111bbbbcccc&\x01j=aaaa1111"), "j=aaaa1111bbbbcccc")
	f.Add([]byte("\x84a\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\xff"), "\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9")
	cbor := []pairingtypes.Metadata{{Name: "content-type", Value: "application/cbor"}}
	f.Fuzz(func(t *testing.T, body []byte, text string) {
		requireOpaqueLosesWhatOnePieceAtATimeLost(t, body, text)
		write := &RestMessage{Msg: body, IsWrite: true}
		write.Headers = cbor
		requireLosesWhatOneValueAtATimeLost(t, write, text)
	})
}

// An opaque body of many pieces, "AAAAAAAA\x00" over and over, whose node echoes it JSON-escaped, so
// the reply holds every piece and never the body whole: the old redaction searched the reply once
// for each of the body's pieces, the same piece included.
func BenchmarkRedactOpaqueBody(b *testing.B) {
	for _, size := range []int{64 << 10, 256 << 10, 4 << 20} {
		body := []byte(strings.Repeat("AAAAAAAA\x00", size/9))
		escaped, err := json.Marshal(string(body))
		require.NoError(b, err)
		text := `{"message":"invalid transaction","transaction":` + string(escaped) + `}`
		name := fmt.Sprintf("pieces=%d", size/9)
		b.Run(name+"/one_pass", func(b *testing.B) {
			b.SetBytes(int64(len(text)))
			b.ReportAllocs()
			for b.Loop() {
				RedactOpaqueBody(text, body)
			}
		})
		b.Run(name+"/one_piece_at_a_time", func(b *testing.B) {
			if size > 256<<10 {
				b.Skip("each piece searches the whole reply: hours at this size")
			}
			b.SetBytes(int64(len(text)))
			b.ReportAllocs()
			for b.Loop() {
				redactOpaqueBodyOnePieceAtATime(text, body)
			}
		})
	}

	// A 4 MiB body of distinct pieces whose node echoes it as it came, in a short envelope: the body
	// whole covers the line but the envelope.
	var distinct strings.Builder
	for i := 0; distinct.Len() < 4<<20; i++ {
		fmt.Fprintf(&distinct, "%08x\x00", i)
	}
	distinctBody := []byte(distinct.String())
	distinctText := `{"error":"transaction refused","tx":"` + distinct.String() + `"}`
	// The same echo after a message of 1 KiB: more text around the body than its pieces are long.
	message := strings.Repeat("transaction refused: ", 1024/len("transaction refused: "))
	messageText := `{"error":"` + message + `","tx":"` + distinct.String() + `"}`
	// The same piece over and over beside a line shorter than two of them.
	repeated := []byte(strings.Repeat("AAAAAAAA\x00", (4<<20)/9))
	for _, c := range []struct {
		name string
		body []byte
		text string
	}{
		{fmt.Sprintf("distinct_pieces=%d, echoed in an envelope", len(distinctBody)/9), distinctBody, distinctText},
		{fmt.Sprintf("distinct_pieces=%d, echoed after a 1 KiB message", len(distinctBody)/9), distinctBody, messageText},
		{fmt.Sprintf("pieces=%d, a 12-byte line", len(repeated)/9), repeated, "bad AAAAAAAA"},
	} {
		b.Run(c.name+"/one_pass", func(b *testing.B) {
			b.SetBytes(int64(len(c.text)))
			b.ReportAllocs()
			for b.Loop() {
				RedactOpaqueBody(c.text, c.body)
			}
		})
		b.Run(c.name+"/one_piece_at_a_time", func(b *testing.B) {
			b.SetBytes(int64(len(c.text)))
			b.ReportAllocs()
			for b.Loop() {
				redactOpaqueBodyOnePieceAtATime(c.text, c.body)
			}
		})
	}
}

// A write whose node reply echoes it, as measured in MAG-6270 (100, 1,000 and 16,000 values), and a
// value beside a field that is no value but starts as the value does, which makes a search that
// walks a trie from every byte quadratic.
func BenchmarkRestMessage_RedactSignedBytes(b *testing.B) {
	type bench struct {
		name       string
		body, text string
	}
	var benches []bench
	for _, n := range []int{100, 1000, 16000} {
		values := make([]string, n)
		raw := make([]byte, 7)
		for i := range values {
			for j := range raw {
				raw[j] = byte(i*31 + j*7 + i>>8)
			}
			values[i] = base64.RawStdEncoding.EncodeToString(raw) + strconv.Itoa(i%10)
		}
		body, err := json.Marshal(map[string]any{"tx": values})
		require.NoError(b, err)
		benches = append(benches, bench{fmt.Sprintf("values=%d", n), string(body), `{"code":3,"message":"invalid tx","request":` + string(body) + `}`})
		if n == 16000 {
			// The node's own error, which holds none of the values but is longer than each.
			benches = append(benches, bench{fmt.Sprintf("values=%d, a node error that holds none", n), string(body), refusedTxReason})
		}
	}
	// One 4 MiB value, base64 with + and / in it, so each of its three forms differs, echoed whole.
	big := make([]byte, 3<<20)
	for i := range big {
		big[i] = byte(i*131 + i>>9)
	}
	bigBody := `{"tx_bytes":"` + base64.StdEncoding.EncodeToString(big) + `","mode":"BROADCAST_MODE_SYNC"}`
	benches = append(benches, bench{"one 4 MiB value", bigBody, `{"code":3,"message":"invalid tx","request":` + bigBody + `}`})
	benches = append(benches, bench{"one 4 MiB value, a node error that holds none", bigBody, refusedTxReason})
	prefix := strings.Repeat("A", 1<<20)
	prefixBody := `{"tx":"` + prefix + `1","memo":"` + prefix + `B"}`
	benches = append(benches, bench{"a value beside a 1 MiB field that starts as it does", prefixBody, prefixBody})

	for _, c := range benches {
		write := &RestMessage{Msg: []byte(c.body), IsWrite: true}
		b.Run(c.name+"/one_pass", func(b *testing.B) {
			b.SetBytes(int64(len(c.text)))
			b.ReportAllocs()
			for b.Loop() {
				write.RedactSignedBytes(c.text)
			}
		})
		b.Run(c.name+"/one_value_at_a_time", func(b *testing.B) {
			b.SetBytes(int64(len(c.text)))
			b.ReportAllocs()
			for b.Loop() {
				redactSignedBytesOneValueAtATime(write, c.text)
			}
		})
	}
}

// refusedTxReason is a Cosmos node's reason for refusing a transaction: a log line's text that holds
// none of the request's values.
const refusedTxReason = `{"code":4,"message":"signature verification failed; please verify account number (17) and chain-id (cosmoshub-4): unauthorized","details":[]}`

// randomString is length characters of alphabet, picked at random.
func randomString(r *rand.Rand, alphabet string, length int) string {
	characters := []rune(alphabet)
	out := make([]rune, length)
	for i := range out {
		out[i] = characters[r.IntN(len(characters))]
	}
	return string(out)
}

// The values the configuration registered as secrets come out of a write's text before the write's
// own values and an opaque body's pieces, so a value or a piece that overlaps one takes no part of
// it, and the line keeps none of it once RedactSecrets has read it, as every log line does.
func TestRedactSignedBytes_TheRegisteredSecretsComeOutFirst(t *testing.T) {
	// The registry is the process's own; this value appears in no other test of this package.
	const key = "NODEKEY93XQ7SECRET"
	utils.RegisterSecrets(key)
	inURL := `Post "https://eth.example.com/v2/` + key + `": EOF`
	for _, c := range []struct{ name, text, value, want string }{
		{"a value that ends inside the secret", inURL, "example.com/v2/N", `Post "https://eth.example.com/[redacted]": EOF`},
		{"a value that starts inside the secret", "bad key " + key + "=0 for tx", "SECRET=0 for", "bad key [redacted]=0 for tx"},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Contains(t, c.text, c.value, "setup: the value overlaps the secret")
			write := &RestMessage{Msg: []byte(`{"tx_bytes":"` + c.value + `"}`), IsWrite: true}
			require.Equal(t, c.want, utils.RedactSecrets(write.RedactSignedBytes(c.text)))
		})
	}
	t.Run("an opaque body's piece that ends inside the secret", func(t *testing.T) {
		body := []byte("\x00\x01example.com/v2/N\x00")
		require.Equal(t, `Post "https://eth.example.com/[redacted]": EOF`, utils.RedactSecrets(RedactOpaqueBody(inURL, body)))
	})
}
