package rpcInterfaceMessages

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// redactSignedBytesOneValueAtATime is RestMessage.RedactSignedBytes as it was before MAG-6270: each
// value, longest first, in each of its forms, searched for and replaced in turn. The tests hold the
// one-pass redaction to it.
func redactSignedBytesOneValueAtATime(rm *RestMessage, text string) string {
	if !rm.CarriesSignedBytes() || text == "" {
		return text
	}
	if RESTBodyIsOpaque(RESTContentType(rm.GetHeaders()), rm.Msg) {
		text = RedactOpaqueBody(text, rm.Msg)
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

// occurrencesOverlap reports whether two places text holds values at share a byte: two values, or
// one value twice.
func occurrencesOverlap(text string, values []string) bool {
	seen := map[string]bool{}
	var occurrences []valuesSpan
	for _, value := range values {
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		for from := 0; ; {
			at := strings.Index(text[from:], value)
			if at < 0 {
				break
			}
			occurrences = append(occurrences, valuesSpan{from + at, from + at + len(value)})
			from += at + 1
		}
	}
	sort.Slice(occurrences, func(i, j int) bool { return occurrences[i].start < occurrences[j].start })
	reach := -1
	for _, occurrence := range occurrences {
		if occurrence.start < reach {
			return true
		}
		reach = max(reach, occurrence.end)
	}
	return false
}

// canMeetAMarker reports whether value could be read in a [REDACTED:<n>] marker, or across one and
// the text beside it: only then can a redaction's own marker make or break a match, which neither
// redaction is about.
func canMeetAMarker(value string) bool {
	return strings.ContainsAny(value, "[]:")
}

// requireLosesWhatOneValueAtATimeLost holds RedactSignedBytes on a write of body to the redaction
// before MAG-6270: (a) every form of a value the old redaction took out of text, the new one takes out
// too, and (b) where no two places text holds values at overlap, both give the same line.
func requireLosesWhatOneValueAtATimeLost(t testing.TB, body, text string, msgAndArgs ...any) {
	t.Helper()
	write := &RestMessage{Msg: []byte(body), IsWrite: true}
	got := write.RedactSignedBytes(text)
	want := redactSignedBytesOneValueAtATime(write, text)
	forms := restSignedValueForms(restRequestSignedValues(write.Msg))
	markerFree := true
	for _, form := range forms {
		if canMeetAMarker(form) {
			markerFree = false
			continue
		}
		if !strings.Contains(want, form) {
			require.NotContains(t, got, form, msgAndArgs...)
		}
	}
	if markerFree && !RESTBodyIsOpaque("", write.Msg) && !occurrencesOverlap(text, forms) {
		require.Equal(t, want, got, msgAndArgs...)
	}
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
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, redactValues(c.text, c.values))
		})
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
		require.Equal(t, occurrenceUnion(text, values), automaton.spans(text), "tc #%d, values %q, text %q", tc, values, text)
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
		requireLosesWhatOneValueAtATimeLost(t, body, text.String(), "tc #%d, body %q, text %q", tc, body, text.String())
		write := &RestMessage{Msg: []byte(body), IsWrite: true}
		if write.RedactSignedBytes(text.String()) == redactSignedBytesOneValueAtATime(write, text.String()) {
			equal++
		}
	}
	require.Greater(t, equal, 1000, "setup: most cases have no overlap, so the lines are compared whole")
}

func FuzzRestMessage_RedactSignedBytes(f *testing.F) {
	const stellar = "AAAAAgAAAAB+Ecs01jX14asC/Ny4i1BzFqC/aIuGqTlhTbS1"
	f.Add(`{"tx_bytes":"CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K"}`, `{"message":"invalid tx CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K"}`)
	f.Add(`{"tx":"`+stellar+`"}`, `{"echo":"`+strings.ReplaceAll(stellar, "/", `\/`)+`"}`)
	f.Add("tx="+url.QueryEscape(stellar), "tx="+url.QueryEscape(stellar)+" "+stellar)
	f.Add(`{"a":"AAAA1111","b":"1111BBBB"}`, "AAAA1111BBBB AAAA11111111BBBB")
	f.Add(`{"a":"abcdefgh12","b":"cdefgh12"}`, "abcdefgh12 cdefgh1 cdefgh12")
	f.Fuzz(func(t *testing.T, body, text string) {
		requireLosesWhatOneValueAtATimeLost(t, body, text)
	})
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
	}
	prefix := strings.Repeat("A", 1<<20)
	prefixBody := `{"tx":"` + prefix + `1","memo":"` + prefix + `B"}`
	benches = append(benches, bench{"a value beside a 1 MiB field that starts as it does", prefixBody, prefixBody})

	for _, c := range benches {
		write := &RestMessage{Msg: []byte(c.body), IsWrite: true}
		b.Run(c.name+"/one_pass", func(b *testing.B) {
			b.SetBytes(int64(len(c.text)))
			for b.Loop() {
				write.RedactSignedBytes(c.text)
			}
		})
		b.Run(c.name+"/one_value_at_a_time", func(b *testing.B) {
			b.SetBytes(int64(len(c.text)))
			for b.Loop() {
				redactSignedBytesOneValueAtATime(write, c.text)
			}
		})
	}
}

func randomString(r *rand.Rand, alphabet string, length int) string {
	out := make([]byte, length)
	for i := range out {
		out[i] = alphabet[r.IntN(len(alphabet))]
	}
	return string(out)
}
