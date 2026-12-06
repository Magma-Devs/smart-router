package utils

import (
	"strings"
	"unicode/utf8"
)

// CutMiddleRedacted returns CutMiddle(RedactSecrets(msg), head, tail, marker), or a shorter form of
// it: no part of a secret survives the cut, and its cost follows head, tail and the longest
// registered value, not len(msg). Each part the cut keeps is redacted on its own, and looks for a
// place to stop no further than cutReach past its window.
//
// Redacting two parts of a text apart gives what redacting it whole gives when no redaction runs
// across the place they meet: a split point.
//   - A url match holds no whitespace, "," or brace (cutSplit), so the places on either side of one
//     are split points. These bytes cut a text into runs.
//   - Inside a run, a place is one when no url match in the run can reach it. Every url match holds an
//     anchor (anchorAt), and one that holds a run-cut byte (cutRunCut) holds its anchor before that
//     byte. So a place is a split point when the run has no anchor before the first run-cut byte at or
//     after it, or none at all.
//   - For the head alone, a place inside a run with no anchor from the run's start up to it also
//     will do: a url match that reaches across it starts in the scheme or host before it, which
//     the url pass keeps (RedactURL, redactSchemeLessURLAt), so the text before the place redacts to
//     the start of the whole text's redaction.
//   - Either way, no registered value's form (secretRedactor.covers) and no "[redacted]" mark may run
//     across the place (cutClear).
//   - A part is redacted with the byte before it (redactPart): the url pass reads the byte before a
//     scheme-less match (redactSchemeLessURLAt), and a place can sit right after that byte.
//
// Redaction shortens a part (a url collapses to its host) or lengthens it (a mark is longer than a
// short value), so a part grows past further places until its redaction is as long as its window
// needs. A part that finds no such place within its reach, such as a window inside a url longer than
// the reach, keeps only what it can place: the head the longest start of the redacted text it can, the
// tail the longest end. What it cannot place is left out behind the marker, never shown.
func CutMiddleRedacted(msg string, head, tail int, marker string) string {
	out, _, _ := cutMiddleRedacted(configuredSecrets.Load(), msg, head, tail, marker)
	return out
}

// FormatLongStringRedacted is FormatLongString for a field the log layer redacts after the cut: a
// msg FormatLongString would shorten is redacted before it is cut, by CutMiddleRedacted, so no part
// of a secret survives the cut. A msg it keeps whole comes back as is, for the log layer to redact.
func FormatLongStringRedacted(msg string, maxCharacters int) string {
	if maxCharacters == 0 || len(msg) <= maxCharacters {
		return msg
	}
	postfixLen := maxCharacters / 3
	return CutMiddleRedacted(msg, maxCharacters-postfixLen, postfixLen, "...truncated...")
}

// CutHeadRedacted returns the first maxBytes bytes of RedactSecrets(msg) followed by marker, or a
// shorter start of it, as CutMiddleRedacted keeps a head: no part of a secret survives the cut, and
// its cost follows maxBytes, not len(msg). A msg of at most maxBytes bytes comes back as is, for its
// reader to redact; so does one whose redaction is that short.
func CutHeadRedacted(msg string, maxBytes int, marker string) string {
	if maxBytes < 0 || len(msg) <= maxBytes {
		return msg
	}
	r := configuredSecrets.Load()
	front, _, p := headPart(r, msg, maxBytes, min(len(msg), maxBytes+1+cutReach(r, maxBytes, 0)))
	// A head that read msg to its end is no longer than the reach, so msg is redacted whole: whole
	// when its redaction fits, and with the marker after the head when the head had to cut it.
	if p == len(msg) {
		if whole := redactSecretsWith(r, msg); len(whole) <= maxBytes {
			return whole
		}
	}
	return front + marker
}

// cutReach is how far past its window a part of a cut looks for a place to stop: as far again as
// the whole cut keeps, and the longest form a registered value takes, so a value across the window's
// edge is passed whole.
func cutReach(r *secretRedactor, head, tail int) int {
	return head + tail + r.longest()
}

// cutMiddleRedacted is CutMiddleRedacted with the registered values r holds. It also returns how
// many bytes of msg it redacted, and whether the output is CutMiddle(redactSecretsWith(r, msg))
// rather than a shorter form of it.
func cutMiddleRedacted(r *secretRedactor, msg string, head, tail int, marker string) (string, int, bool) {
	n := len(msg)
	reach := cutReach(r, head, tail)
	// A msg whose two parts could reach each other is redacted whole: it is short.
	if head < 0 || tail < 0 || head+tail >= n || n <= head+tail+2*reach+1 {
		return CutMiddle(redactSecretsWith(r, msg), head, tail, marker), n, true
	}
	front, frontExact, p := headPart(r, msg, head, head+1+reach)
	back, backExact, q := tailPart(r, msg, tail, n-tail-reach)
	return front + marker + back, p + n - q, frontExact && backExact
}

// headPart returns the head a cut keeps of msg redacted: its first head bytes, cut on a rune
// boundary, and true; or, when no place at most limit lets it show them all, the longest start of
// the redaction it can show, and false. It also returns how much of msg it redacted.
func headPart(r *secretRedactor, msg string, head, limit int) (string, bool, int) {
	if head == 0 {
		return "", true, 0
	}
	// front is msg[:p] redacted, p a split point.
	front, p := "", 0
	for len(front) <= head && p < len(msg) {
		from := p + head + 1 - len(front)
		if from > limit {
			break
		}
		next := headSplit(r, msg, from, limit)
		if next < 0 {
			break
		}
		front += redactPart(r, msg, p, next)
		p = next
	}
	if len(front) > head {
		return front[:runeStartAtOrBefore(front, head)], true, p
	}
	if p == len(msg) {
		return front, true, p
	}
	// A place in the run the window ends in, with no anchor before it in the run, still starts the
	// redaction. Past p, only registered values change the text there, so this rarely loops.
	best, used := front, p
	for from := p + head + 1 - len(front); from <= limit; {
		place := anchorFreePlace(r, msg, from, limit)
		if place < 0 {
			break
		}
		f := front + redactPart(r, msg, p, place)
		best, used = f, place
		if len(f) > head {
			return f[:runeStartAtOrBefore(f, head)], true, place
		}
		from = place + head + 1 - len(f)
	}
	if used == p {
		// The last split byte before where the window ends is a split point too.
		for j := min(limit, p+head+1-len(front)) - 1; j >= p; j-- {
			if cutClass[msg[j]]&cutSplit != 0 && !r.covers(msg, j) {
				best, used = front+redactPart(r, msg, p, j+1), j+1
				break
			}
		}
	}
	if len(best) > head {
		return best[:runeStartAtOrBefore(best, head)], true, used
	}
	// The whole cut's head can fall up to a rune's length short of head, where a rune it would split
	// starts, so a shorter head keeps no more than that.
	return wholeRunesEnd(best[:min(len(best), max(0, head-utf8.UTFMax+1))]), false, used
}

// tailPart returns the tail a cut keeps of msg redacted: its last tail bytes, cut on a rune
// boundary, and true; or, when no place at or above floor lets it show them all, the longest end of
// the redaction it can show, and false. It also returns where in msg the redacted part starts.
func tailPart(r *secretRedactor, msg string, tail, floor int) (string, bool, int) {
	n := len(msg)
	if tail == 0 {
		return "", true, n
	}
	// back is msg[q:] redacted, q a split point.
	back, q := "", n
	for len(back) < tail {
		to := q - (tail - len(back))
		if to < floor {
			break
		}
		prev := tailSplit(r, msg, to, floor)
		if prev < 0 {
			break
		}
		back = redactPart(r, msg, prev, q) + back
		q = prev
	}
	if len(back) < tail {
		// The first split byte inside the window is a split point too: the place before it.
		for j := max(floor, q-(tail-len(back))); j < q; j++ {
			if cutClass[msg[j]]&cutSplit != 0 && !r.covers(msg, j) {
				back = redactPart(r, msg, j, q) + back
				q = j
				break
			}
		}
	}
	if len(back) >= tail {
		return back[runeStartAtOrAfter(back, len(back)-tail):], true, q
	}
	// As for the head: the whole cut's tail can be up to a rune's length short of tail.
	back = back[len(back)-min(len(back), max(0, tail-utf8.UTFMax+1)):]
	return back[runeStartAtOrAfter(back, 0):], false, q
}

// redactPart is msg[from:to] redacted as a part of msg: the url pass reads the byte before a match
// (redactSchemeLessURLAt), and for a match at the part's start that byte is msg's, before the part.
func redactPart(r *secretRedactor, msg string, from, to int) string {
	var before byte
	if from > 0 {
		before = msg[from-1]
	}
	return redactSecretsAfter(r, before, msg[from:to])
}

// wholeRunesEnd returns s without a rune its end cuts short.
func wholeRunesEnd(s string) string {
	if s == "" {
		return s
	}
	if i := runeStartAtOrBefore(s, len(s)-1); !utf8.FullRuneInString(s[i:]) {
		return s[:i]
	}
	return s
}

// headSplit returns the first split point of s at or after from (from >= 1) and at most limit, or -1
// when it finds none it can prove without reading s at or past limit.
func headSplit(r *secretRedactor, s string, from, limit int) int {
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
	for ; k < limit; k++ {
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
			k = runLast(s, k, limit)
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
			for k+1 < limit && cutClass[s[k+1]]&(cutSplit|cutRunCut|cutTrigger) == 0 {
				k++
			}
		}
	}
	if limit < n {
		return -1
	}
	if !anchored && candidate >= 0 {
		return candidate
	}
	return n
}

// anchorFreePlace returns the first place in [from, limit] inside the run s[from-1] is in, with no
// anchor in the run before it, no registered value or mark across it (cutClear), and a rune starting
// at it; or -1. s[:place] redacts to the start of s's redaction (CutMiddleRedacted).
func anchorFreePlace(r *secretRedactor, s string, from, limit int) int {
	k := from - 1
	if cutClass[s[k]]&cutSplit != 0 {
		return -1
	}
	r0 := k
	for r0 > 0 && cutClass[s[r0-1]]&cutSplit == 0 {
		r0--
	}
	for j := r0; j < k; j++ {
		if anchorAt(s, j) {
			return -1
		}
	}
	for ; k < limit && cutClass[s[k]]&cutSplit == 0; k++ {
		if anchorAt(s, k) {
			return -1
		}
		if cutClear(r, s, k) && (k+1 == len(s) || utf8.RuneStart(s[k+1])) {
			return k + 1
		}
	}
	return -1
}

// tailSplit returns the last split point of s in (floor, to], or -1 when it finds none it can prove
// without reading s below floor.
func tailSplit(r *secretRedactor, s string, to, floor int) int {
	n := len(s)
	for j := to - 1; j >= floor; {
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
		// The run's start, and its first anchor at or before v. A run that starts below floor may
		// hold an anchor there, so no place in it is proved.
		r0, first := v+1, -1
		for {
			for r0 > floor && cutClass[s[r0-1]]&(cutSplit|cutTrigger) == 0 {
				r0--
			}
			if r0 == floor || cutClass[s[r0-1]]&cutSplit != 0 {
				break
			}
			if r0--; anchorAt(s, r0) {
				first = r0
			}
		}
		if r0 == floor && floor > 0 && cutClass[s[floor-1]]&cutSplit == 0 {
			return -1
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
		for i := limit; i >= r0; i-- {
			if cutClear(r, s, i) {
				return i + 1
			}
		}
		j = r0 - 1
	}
	return -1
}

// runLast returns the index of the last byte of the run holding s[k], or limit-1 when the run goes
// on past it.
func runLast(s string, k, limit int) int {
	for k+1 < limit && cutClass[s[k+1]]&cutSplit == 0 {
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
	// match with leaves them out (urlStop, queryStop, the quoted query values', raw and escaped), as
	// do the scheme and host classes and the repeated-mark pattern, so no url match holds one.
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
