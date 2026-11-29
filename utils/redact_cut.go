package utils

import "strings"

// CutMiddleRedacted returns CutMiddle(RedactSecrets(msg), head, tail, marker), byte for byte, but
// redacts only the parts of msg the cut keeps, so its cost follows head and tail, not len(msg).
//
// Redacting two parts of a text apart gives what redacting it whole gives when no redaction runs
// across the place they meet: a split point. The bound on how far a part reaches past its window
// comes from the redaction rules themselves:
//   - A url match holds no whitespace, "," or brace (cutSplit), so the place just after one is a
//     split point. These bytes cut a text into runs.
//   - Inside a run, a place is one when no url match in the run can reach it. Every url match holds an
//     anchor (anchorAt), and one that holds a run-cut byte (cutRunCut) holds its anchor before that
//     byte. So a place is a split point when the run has no anchor before the first run-cut byte at or
//     after it, or none at all.
//   - Either way, no registered value's form (secretRedactor.covers) and no "[redacted]" mark may run
//     across the place (cutClear).
//
// Redaction shortens a part (a url collapses to its host) or lengthens it (a mark is longer than a
// short value), so a part grows past further split points until its redaction is as long as its
// window needs. A text with no split point near a window, such as one url that spans it, is redacted
// whole: the same output, at RedactSecrets' cost.
func CutMiddleRedacted(msg string, head, tail int, marker string) string {
	out, _ := cutMiddleRedacted(configuredSecrets.Load(), msg, head, tail, marker)
	return out
}

// FormatLongStringRedacted is FormatLongString for a field the log layer redacts after the cut: a
// msg FormatLongString would shorten is redacted before it is cut, at CutMiddleRedacted's cost, so a
// registered value the cut splits leaves no fragment. A msg it keeps whole comes back as is, for the
// log layer to redact.
func FormatLongStringRedacted(msg string, maxCharacters int) string {
	if maxCharacters == 0 || len(msg) <= maxCharacters {
		return msg
	}
	postfixLen := maxCharacters / 3
	return CutMiddleRedacted(msg, maxCharacters-postfixLen, postfixLen, "...truncated...")
}

// cutMiddleRedacted is CutMiddleRedacted with the registered values r holds. It also returns how
// many bytes of msg it redacted.
func cutMiddleRedacted(r *secretRedactor, msg string, head, tail int, marker string) (string, int) {
	n := len(msg)
	if head < 0 || tail < 0 || head+tail >= n {
		return CutMiddle(redactSecretsWith(r, msg), head, tail, marker), n
	}
	// The head: msg[:p] redacted, grown to head+1 bytes, because CutMiddle reads the byte at head
	// to find the rune boundary it cuts at.
	front, p := "", 0
	for len(front) <= head && p < n {
		next := headSplit(r, msg, p+head+1-len(front))
		front += redactSecretsWith(r, msg[p:next])
		p = next
	}
	if p == n {
		return CutMiddle(front, head, tail, marker), n
	}
	// The tail: msg[q:] redacted, grown to tail bytes, never into the head's part. When it meets the
	// head's part, front+back is the whole text redacted.
	back, q := "", n
	for len(back) < tail && q > p {
		prev := tailSplit(r, msg, q-(tail-len(back)), p)
		back = redactSecretsWith(r, msg[prev:q]) + back
		q = prev
	}
	if q == p {
		return CutMiddle(front+back, head, tail, marker), n
	}
	return front[:runeStartAtOrBefore(front, head)] + marker + back[runeStartAtOrAfter(back, len(back)-tail):], p + n - q
}

// headSplit returns the first split point of s at or after from (from >= 1), or len(s).
func headSplit(r *secretRedactor, s string, from int) int {
	n := len(s)
	if from >= n {
		return n
	}
	k := from - 1
	// The run holding s[k], and whether an anchor sits in it before k.
	r0 := k
	for r0 > 0 && cutClass[s[r0-1]]&cutSplit == 0 {
		r0--
	}
	anchored := false
	for j := r0; j < k && !anchored; j++ {
		anchored = anchorAt(s, j)
	}
	// candidate is the first place at or after from a cut inside the run may take. It is a split
	// point once the run shows a run-cut byte at or after it, or ends, with no anchor before.
	candidate := -1
	for ; k < n; k++ {
		class := cutClass[s[k]]
		if class&cutSplit != 0 {
			if !anchored && candidate >= 0 {
				return candidate
			}
			if !r.covers(s, k) {
				return k + 1
			}
			// A registered value holds the byte. Its mark ends a url match all the same.
			anchored, candidate = false, -1
			continue
		}
		if anchored {
			k = runLast(s, k)
			continue
		}
		if class&cutTrigger != 0 && anchorAt(s, k) {
			anchored = true
			continue
		}
		if candidate < 0 && cutClear(r, s, k) {
			candidate = k + 1
		}
		if candidate >= 0 {
			if class&cutRunCut != 0 {
				return candidate
			}
			// Nothing but a run-cut byte, an anchor or the run's end decides now.
			for k+1 < n && cutClass[s[k+1]]&(cutSplit|cutRunCut|cutTrigger) == 0 {
				k++
			}
		}
	}
	if !anchored && candidate >= 0 {
		return candidate
	}
	return n
}

// tailSplit returns the last split point of s in (lo, to], or lo, a split point too.
func tailSplit(r *secretRedactor, s string, to, lo int) int {
	n := len(s)
	for j := to - 1; j >= lo; {
		if cutClass[s[j]]&cutSplit != 0 {
			if !r.covers(s, j) {
				return j + 1
			}
			j--
			continue
		}
		// A cut after s[j], inside a run, is a split point when the run shows a run-cut byte at or
		// after j, or ends, with no anchor from its start to there. v is that byte, or the run's last.
		v := j
		for cutClass[s[v]]&cutRunCut == 0 && v+1 < n && cutClass[s[v+1]]&cutSplit == 0 {
			v++
		}
		// The run's start, and its first anchor at or before v.
		r0, first := v+1, -1
		for {
			for r0 > 0 && cutClass[s[r0-1]]&(cutSplit|cutTrigger) == 0 {
				r0--
			}
			if r0 == 0 || cutClass[s[r0-1]]&cutSplit != 0 {
				break
			}
			if r0--; anchorAt(s, r0) {
				first = r0
			}
		}
		// With an anchor, a cut must come no later than just after the last run-cut byte before it.
		limit := j
		if first >= 0 {
			limit = -1
			for i := min(first-1, j); i >= r0; i-- {
				if cutClass[s[i]]&cutRunCut != 0 {
					limit = i
					break
				}
			}
		}
		for i := limit; i >= max(r0, lo); i-- {
			if cutClear(r, s, i) {
				return i + 1
			}
		}
		j = r0 - 1
	}
	return lo
}

// runLast returns the index of the last byte of the run holding s[k].
func runLast(s string, k int) int {
	for k+1 < len(s) && cutClass[s[k+1]]&cutSplit == 0 {
		k++
	}
	return k
}

// cutClear reports whether a cut between s[k] and s[k+1], inside a run, leaves every
// "[redacted]" in the text whole: no registered value's form runs across it, no mark sits across it,
// and no mark starts right after it. The repeated-mark pattern joins "/[redacted]" to the marks
// after it with no url anchor, so a cut there would keep apart marks the whole text joins.
func cutClear(r *secretRedactor, s string, k int) bool {
	if k+1 < len(s) && (s[k+1] == '[' || r.covers(s, k+1)) || r.covers(s, k) {
		return false
	}
	for i := max(0, k+2-len(RedactedMark)); i <= k; i++ {
		if strings.HasPrefix(s[i:], RedactedMark) {
			return false
		}
	}
	return true
}

// anchorAt reports whether s[k] marks a url anchor. Every url RedactSecrets matches holds one: a
// scheme's "<scheme byte>:" (urlInText, escapedURLInText), and for schemeLessURLInText a host's
// "<label byte>:" before a port, a dot between two label bytes, or "localhost". The mark is the ":",
// the ".", or the "l" that starts "localhost". No anchor holds a split byte, so one sits in a single
// run.
func anchorAt(s string, k int) bool {
	switch s[k] {
	case ':':
		return k > 0 && cutClass[s[k-1]]&cutScheme != 0
	case '.':
		return k > 0 && k+1 < len(s) && cutClass[s[k-1]]&cutLabel != 0 && cutClass[s[k+1]]&cutLabel != 0
	case 'l':
		return strings.HasPrefix(s[k:], "localhost")
	}
	return false
}

// The byte classes the split points are read by.
const (
	// cutSplit: whitespace (the patterns' \s), "," and the braces. Every class the url patterns
	// match with leaves them out (urlStop, queryStop, the quoted query value's), as do the scheme
	// and host classes and the repeated-mark pattern, so no url match holds one.
	cutSplit = 1 << iota
	// cutScheme: a byte a scheme is made of, [a-zA-Z0-9+.-].
	cutScheme
	// cutLabel: a byte a host label is made of, [a-zA-Z0-9-].
	cutLabel
	// cutRunCut: an ASCII byte no scheme, host, anchor or mark is made of, and no word byte. A url
	// match that holds one holds its scheme or host, and so its anchor, before it.
	cutRunCut
	// cutTrigger: a byte anchorAt may mark.
	cutTrigger
)

var cutClass = func() (classes [256]uint8) {
	for c := 0; c < 256; c++ {
		b := byte(c)
		letter := 'a' <= b && b <= 'z' || 'A' <= b && b <= 'Z'
		digit := '0' <= b && b <= '9'
		switch b {
		case ' ', '\t', '\n', '\f', '\r', ',', '{', '}':
			classes[c] |= cutSplit
		}
		if letter || digit || b == '+' || b == '.' || b == '-' {
			classes[c] |= cutScheme
		}
		if letter || digit || b == '-' {
			classes[c] |= cutLabel
		}
		if b < 0x80 && classes[c] == 0 && b != '_' && b != ':' && b != '[' && b != ']' {
			classes[c] |= cutRunCut
		}
		if b == ':' || b == '.' || b == 'l' {
			classes[c] |= cutTrigger
		}
	}
	return classes
}()
