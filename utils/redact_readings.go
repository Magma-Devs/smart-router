package utils

import (
	"regexp"
	"sort"
	"strings"
)

// escapedValueOpen opens a query value in escaped quotes (queryChar).
const escapedValueOpen = `=\"`

// redactURLs rewrites each url in s with RedactURL: the scheme pass, then the scheme-less one. A run
// of s between split bytes that holds a value in escaped quotes is read twice: with the value read
// whole (urlInText, schemeLessURLInText), and as a text with none is read (rawURLInText,
// rawSchemeLessURLInText). Every byte either reading withholds is withheld (keptByBoth), so reading
// such a value whole never withholds less than reading the text without it does, whichever quote the
// url's next value pairs with. The rest of s is read once (byRuns, readTwice).
func redactURLs(s string) string {
	return byRuns(s, readOnce, readTwice)
}

// readOnce is the url passes over s, each url rewritten with RedactURL.
func readOnce(s string) string {
	s = urlInText.ReplaceAllStringFunc(s, RedactURL)
	return schemeLessURLInText.ReplaceAllStringFunc(s, RedactURL)
}

// readTwice is redactURLs for a run that holds a value in escaped quotes. The two readings take the
// same urls until a url of the first holds `=\"`: wherever a pattern takes no value in escaped
// quotes, it takes what its raw form takes, and the scheme-less pass then reads the same text. So a
// run whose urls hold none is read once.
func readTwice(run string) string {
	whole := readURLs(run, urlInText, schemeLessURLInText)
	if !whole.escapedValue {
		return whole.text
	}
	return keptByBoth(run, whole, readURLs(run, rawURLInText, rawSchemeLessURLInText))
}

// byRuns is once(s), except that each run of s between split bytes (cutSplit) that holds a value in
// escaped quotes, `=\"`, is written by twice. No url match holds a split byte, so the url passes read
// a run alone as they read it inside s, and the extra reading costs what those runs are long, not
// what s is.
func byRuns(s string, once, twice func(string) string) string {
	i := strings.Index(s, escapedValueOpen)
	if i < 0 {
		return once(s)
	}
	var out strings.Builder
	out.Grow(len(s))
	last := 0
	for i >= 0 {
		start, end := i, i+len(escapedValueOpen)
		for start > last && cutClass[s[start-1]]&cutSplit == 0 {
			start--
		}
		for end < len(s) && cutClass[s[end]]&cutSplit == 0 {
			end++
		}
		if last < start {
			out.WriteString(once(s[last:start]))
		}
		out.WriteString(twice(s[start:end]))
		last = end
		if i = strings.Index(s[end:], escapedValueOpen); i >= 0 {
			i += end
		}
	}
	if last < len(s) {
		out.WriteString(once(s[last:]))
	}
	return out.String()
}

// replaceCovered is ReplaceURLs over both readings: each run of bytes a url of either covers gives way
// to one replacement.
func replaceCovered(s, replacement string, patterns ...*regexp.Regexp) string {
	covered := make([]bool, len(s))
	for _, re := range patterns {
		for _, loc := range re.FindAllStringIndex(s, -1) {
			for k := loc[0]; k < loc[1]; k++ {
				covered[k] = true
			}
		}
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		if !covered[i] {
			b.WriteByte(s[i])
			i++
			continue
		}
		for i < len(s) && covered[i] {
			i++
		}
		b.WriteString(replacement)
	}
	return b.String()
}

// reading is what the url passes write for a text: its text, made of spans in order, each a part of
// the text read, kept, or bytes RedactURL wrote.
type reading struct {
	text  string
	spans []span
	// escapedValue reports whether a url the passes matched holds `=\"` (escapedValueOpen).
	escapedValue bool
}

// span is a part of a reading's text: the bytes [from, to) of the text read, or, when written is
// set, bytes RedactURL wrote.
type span struct {
	from, to int
	written  string
}

func (sp span) len() int {
	if sp.written != "" {
		return len(sp.written)
	}
	return sp.to - sp.from
}

// slice is the span of sp's bytes [i, j).
func (sp span) slice(i, j int) span {
	if sp.written != "" {
		return span{written: sp.written[i:j]}
	}
	return span{from: sp.from + i, to: sp.from + j}
}

// readURLs is s rewritten by each pattern in turn, each url with RedactURL, as a reading.
func readURLs(s string, patterns ...*regexp.Regexp) reading {
	rd := reading{text: s}
	if s != "" {
		rd.spans = []span{{from: 0, to: len(s)}}
	}
	for _, re := range patterns {
		rd = rd.rewrite(re)
	}
	return rd
}

// rewrite is re.ReplaceAllStringFunc(rd.text, RedactURL), as a reading.
func (rd reading) rewrite(re *regexp.Regexp) reading {
	locs := re.FindAllStringIndex(rd.text, -1)
	// A url RedactURL writes back as it is, with no userinfo and nothing after its host to mark,
	// leaves the reading as it is.
	same := true
	for _, loc := range locs {
		url := rd.text[loc[0]:loc[1]]
		rd.escapedValue = rd.escapedValue || strings.Contains(url, escapedValueOpen)
		schemeEnd, hostStart, hostEnd, mark := urlParts(url)
		same = same && schemeEnd == hostStart && hostStart < hostEnd && !mark
	}
	if same {
		return rd
	}
	out := reading{spans: make([]span, 0, len(rd.spans)+3*len(locs)), escapedValue: rd.escapedValue}
	var b strings.Builder
	b.Grow(len(rd.text))
	// rd.spans[i] starts at rd.text[at].
	i, at := 0, 0
	copyOut := func(lo, hi int) {
		if lo >= hi {
			return
		}
		b.WriteString(rd.text[lo:hi])
		for at+rd.spans[i].len() <= lo {
			at += rd.spans[i].len()
			i++
		}
		for lo < hi {
			sp := rd.spans[i]
			n := sp.len()
			j := min(hi-at, n)
			out.spans = append(out.spans, sp.slice(lo-at, j))
			lo = at + j
			if j == n {
				at += n
				i++
			}
		}
	}
	last := 0
	for _, loc := range locs {
		copyOut(last, loc[0])
		schemeEnd, hostStart, hostEnd, mark := urlParts(rd.text[loc[0]:loc[1]])
		copyOut(loc[0], loc[0]+schemeEnd)
		switch {
		case hostStart == hostEnd:
		case !mark:
			copyOut(loc[0]+hostStart, loc[1])
		default:
			copyOut(loc[0]+hostStart, loc[0]+hostEnd)
			b.WriteString(RedactedURLMark)
			out.spans = append(out.spans, span{written: RedactedURLMark})
		}
		last = loc[1]
	}
	copyOut(last, len(rd.text))
	out.text = b.String()
	return out
}

// keep is a run of the text read, [from, to), that a reading keeps.
type keep struct{ from, to int }

// write is what a reading wrote after the bytes before at it keeps, and before the next byte it
// keeps: in place of the run of bytes it leaves out from at.
type write struct {
	at   int
	text string
}

// keptAndWritten returns the runs of the text read that rd keeps, in order, and what it wrote in
// place of each run it leaves out, in order.
func (rd reading) keptAndWritten() ([]keep, []write) {
	keeps := make([]keep, 0, len(rd.spans))
	writes := make([]write, 0, len(rd.spans))
	at := 0
	for _, sp := range rd.spans {
		if sp.written == "" {
			if n := len(keeps); n > 0 && keeps[n-1].to == sp.from {
				keeps[n-1].to = sp.to
			} else {
				keeps = append(keeps, keep{sp.from, sp.to})
			}
			at = sp.to
			continue
		}
		if n := len(writes); n > 0 && writes[n-1].at == at {
			writes[n-1].text += sp.written
		} else {
			writes = append(writes, write{at, sp.written})
		}
	}
	return keeps, writes
}

// keptByBoth writes s with each byte either reading leaves out withheld: the bytes both keep, in
// order. In place of a run of bytes left out, it writes what the reading that leaves out that run
// exactly wrote there; when neither does, the mark if either wrote one in it. Where the readings
// agree, it writes what each writes. Its cost follows how many runs the readings keep and write, not
// how long s is.
func keptByBoth(s string, a, b reading) string {
	keptA, writtenA := a.keptAndWritten()
	keptB, writtenB := b.keptAndWritten()
	var out strings.Builder
	out.Grow(len(s))
	// s[:i] is written.
	i := 0
	leftOut := func(j int) {
		if i < j {
			out.WriteString(writtenIn(i, j, keptA, writtenA, keptB, writtenB))
		}
	}
	for ka, kb := 0, 0; ka < len(keptA) && kb < len(keptB); {
		if lo, hi := max(keptA[ka].from, keptB[kb].from), min(keptA[ka].to, keptB[kb].to); lo < hi {
			leftOut(lo)
			out.WriteString(s[lo:hi])
			i = hi
		}
		if keptA[ka].to < keptB[kb].to {
			ka++
		} else {
			kb++
		}
	}
	leftOut(len(s))
	return out.String()
}

// writtenIn is what keptByBoth writes for the run s[i:j] that the readings leave out between them.
func writtenIn(i, j int, keptA []keep, writtenA []write, keptB []keep, writtenB []write) string {
	if !keepsIn(keptA, i, j) {
		return writtenAt(writtenA, i)
	}
	if !keepsIn(keptB, i, j) {
		return writtenAt(writtenB, i)
	}
	if writesIn(writtenA, i, j) || writesIn(writtenB, i, j) {
		return RedactedURLMark
	}
	return ""
}

// keepsIn reports whether keeps holds a byte in [i, j).
func keepsIn(keeps []keep, i, j int) bool {
	k := sort.Search(len(keeps), func(k int) bool { return keeps[k].to > i })
	return k < len(keeps) && keeps[k].from < j
}

// writtenAt is what writes holds at i, or "".
func writtenAt(writes []write, i int) string {
	k := sort.Search(len(writes), func(k int) bool { return writes[k].at >= i })
	if k < len(writes) && writes[k].at == i {
		return writes[k].text
	}
	return ""
}

// writesIn reports whether writes holds a write at an index in [i, j).
func writesIn(writes []write, i, j int) bool {
	k := sort.Search(len(writes), func(k int) bool { return writes[k].at >= i })
	return k < len(writes) && writes[k].at < j
}
