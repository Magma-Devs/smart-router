package utils

import (
	"regexp"
	"strings"
)

// escapedValueOpen opens a query value in escaped quotes (queryChar).
const escapedValueOpen = `=\"`

// redactURLs rewrites each url in s with RedactURL: the scheme pass, then the scheme-less one. A text
// that holds a value in escaped quotes is read twice, with the value read whole (urlInText,
// schemeLessURLInText) and as a text with none is read (rawURLInText, rawSchemeLessURLInText), and
// every byte either reading withholds is withheld (keptByBoth). Reading such a value whole thus never
// withholds less than reading the text without it does, whichever quote the url's next value pairs
// with.
func redactURLs(s string) string {
	if !strings.Contains(s, escapedValueOpen) {
		s = urlInText.ReplaceAllStringFunc(s, RedactURL)
		return schemeLessURLInText.ReplaceAllStringFunc(s, RedactURL)
	}
	return keptByBoth(s,
		readURLs(s, urlInText, schemeLessURLInText),
		readURLs(s, rawURLInText, rawSchemeLessURLInText))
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

// reading is what the url passes write for a text, with, for each of its bytes, the index in the text
// it was copied from, or -1 for a byte RedactURL wrote.
type reading struct {
	text string
	from []int
}

// readURLs is s rewritten by each pattern in turn, each url with RedactURL, as a reading.
func readURLs(s string, patterns ...*regexp.Regexp) reading {
	rd := reading{text: s, from: make([]int, len(s))}
	for i := range rd.from {
		rd.from[i] = i
	}
	for _, re := range patterns {
		rd = rd.rewrite(re)
	}
	return rd
}

// rewrite is re.ReplaceAllStringFunc(rd.text, RedactURL), as a reading.
func (rd reading) rewrite(re *regexp.Regexp) reading {
	locs := re.FindAllStringIndex(rd.text, -1)
	if locs == nil {
		return rd
	}
	var b strings.Builder
	from := make([]int, 0, len(rd.from))
	copyOut := func(i, j int) {
		b.WriteString(rd.text[i:j])
		from = append(from, rd.from[i:j]...)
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
			for range len(RedactedURLMark) {
				from = append(from, -1)
			}
		}
		last = loc[1]
	}
	copyOut(last, len(rd.text))
	return reading{text: b.String(), from: from}
}

// keptAndWritten returns, for each byte of the text rd read (n bytes), whether rd keeps it; and for
// each run of bytes rd leaves out, what rd wrote in its place, at the run's first index.
func (rd reading) keptAndWritten(n int) ([]bool, []string) {
	kept := make([]bool, n)
	written := make([]string, n+1)
	prev, start := -1, -1
	for k, f := range rd.from {
		if f < 0 {
			if start < 0 {
				start = k
			}
			continue
		}
		if start >= 0 {
			written[prev+1] += rd.text[start:k]
			start = -1
		}
		kept[f] = true
		prev = f
	}
	if start >= 0 {
		written[prev+1] += rd.text[start:]
	}
	return kept, written
}

// keptByBoth writes s with each byte either reading leaves out withheld: the bytes both keep, in
// order. In place of a run of bytes left out, it writes what the reading that leaves out that run
// exactly wrote there; when neither does, the mark if either wrote one in it. Where the readings
// agree, it writes what each writes.
func keptByBoth(s string, a, b reading) string {
	keptA, writtenA := a.keptAndWritten(len(s))
	keptB, writtenB := b.keptAndWritten(len(s))
	var out strings.Builder
	for i := 0; i < len(s); {
		if keptA[i] && keptB[i] {
			out.WriteByte(s[i])
			i++
			continue
		}
		j := i
		for j < len(s) && !(keptA[j] && keptB[j]) {
			j++
		}
		out.WriteString(writtenIn(i, j, keptA, writtenA, keptB, writtenB))
		i = j
	}
	return out.String()
}

// writtenIn is what keptByBoth writes for the run s[i:j] that the readings leave out between them.
func writtenIn(i, j int, keptA []bool, writtenA []string, keptB []bool, writtenB []string) string {
	leavesOut := func(kept []bool) bool {
		for k := i; k < j; k++ {
			if kept[k] {
				return false
			}
		}
		return true
	}
	if leavesOut(keptA) {
		return writtenA[i]
	}
	if leavesOut(keptB) {
		return writtenB[i]
	}
	for k := i; k < j; k++ {
		if writtenA[k] != "" || writtenB[k] != "" {
			return RedactedURLMark
		}
	}
	return ""
}
