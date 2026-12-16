package rpcInterfaceMessages

import (
	"strconv"
	"strings"
)

// signedBytesRunMinUnits is the fewest units a run of encoded bytes holds that a log line loses: one
// more than the 66 characters of the longest id the logs must keep. A Sui address or object id is 0x
// and 64 hex digits, and a digest is 44 base58 characters at most. The shortest signed bytes are
// longer: a Sui signature is 97 bytes, 132 characters in base64 (MAG-4909).
const signedBytesRunMinUnits = 67

// signedBytesUnitAt is the length of the unit of a run of encoded bytes that starts at text[i], or 0
// when none does. A unit is one of:
//   - a character of the base64 alphabet (hex included);
//   - a JSON escape of one of its symbols, so that a client whose encoder escapes them does not split
//     the bytes into pieces short enough to stay: a slash as "\/" or "\u002F", a plus as "\u002B"
//     (.NET's default encoder writes every + so), an equals sign as "\u003D", in either case;
//   - with percent set, a form's percent-encoding of one: "%2B", "%2F" or "%3D", in either case (a
//     REST request's text, such as Stellar's tx=<envelope>; MAG-5256).
//
// At most one kind of unit can start at any byte, so the units from a given start make one chain.
func signedBytesUnitAt(text string, i int, percent bool) int {
	if i >= len(text) {
		return 0
	}
	switch c := text[i]; {
	case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '+', c == '/', c == '=':
		return 1
	case c == '\\':
		if i+1 < len(text) && text[i+1] == '/' {
			return 2
		}
		if i+5 < len(text) && text[i+1] == 'u' && text[i+2] == '0' && text[i+3] == '0' && isBase64SymbolHex(text[i+4], text[i+5]) {
			return 6
		}
	case c == '%':
		if percent && i+2 < len(text) && isBase64SymbolHex(text[i+1], text[i+2]) {
			return 3
		}
	}
	return 0
}

// isBase64SymbolHex reports whether hi and lo are the hex code of a base64 symbol: 2B (+), 2F (/) or
// 3D (=), in either case.
func isBase64SymbolHex(hi, lo byte) bool {
	switch hi {
	case '2':
		return lo == 'b' || lo == 'B' || lo == 'f' || lo == 'F'
	case '3':
		return lo == 'd' || lo == 'D'
	}
	return false
}

// nextSignedBytesRun is the first run of signedBytesRunMinUnits units or more in text at or after
// from, as text[start:end], or -1, -1 when there is none. It is the match a regular expression
// (?:unit){67,} finds, leftmost first and as long as it goes, in one pass over text: the expression
// walks its 67 unrolled copies for every byte, which on a 4 MiB body is a tenth of a second, and
// seconds under the race detector (MAG-6268).
//
// From a start, the run is the whole chain of units there. A chain of fewer units can still hold a
// run that starts inside one of its escapes: from the u of "\u002B" the escape is five units, not one,
// and from the 2 of "%2B", two. The characters inside an escape are all base64, so from its second
// byte the chain is the escape's other bytes, one unit each, then the units after it. That second byte
// is the escape's earliest start and the one with the most units, so it is the only one to try.
func nextSignedBytesRun(text string, from int, percent bool) (start, end int) {
	for i := from; i < len(text); {
		if signedBytesUnitAt(text, i, percent) == 0 {
			i++
			continue
		}
		units, chainEnd := 0, i
		for size := signedBytesUnitAt(text, i, percent); size > 0; size = signedBytesUnitAt(text, chainEnd, percent) {
			units++
			chainEnd += size
		}
		if units >= signedBytesRunMinUnits {
			return i, chainEnd
		}
		at := i
		for k := 0; k < units; k++ {
			size := signedBytesUnitAt(text, at, percent)
			if size > 1 && (size-1)+(units-k-1) >= signedBytesRunMinUnits {
				return at + 1, chainEnd
			}
			at += size
		}
		i = chainEnd
	}
	return -1, -1
}

// redactSignedBytesRuns replaces each run of encoded bytes in text (nextSignedBytesRun) with
// [REDACTED:<n>], n the number of characters taken out, and returns text itself when it replaces none.
//
// A run of letters alone is a word, not bytes, and stays: base64 of 50 bytes or more holds a digit,
// a + or a / all but always (all letters by chance: about once in a million at 67 characters, once
// in 10^12 at a signature's 132).
func redactSignedBytesRuns(text string, percent bool) string {
	if len(text) < signedBytesRunMinUnits {
		return text
	}
	var redacted strings.Builder
	kept := 0
	for from := 0; ; {
		start, end := nextSignedBytesRun(text, from, percent)
		if start < 0 {
			break
		}
		from = end
		run := text[start:end]
		if !strings.ContainsAny(run, "0123456789+/=") {
			continue
		}
		if kept == 0 {
			redacted.Grow(len(text))
		}
		redacted.WriteString(text[kept:start])
		redacted.WriteString("[REDACTED:" + strconv.Itoa(len(run)) + "]")
		kept = end
	}
	if kept == 0 {
		return text
	}
	redacted.WriteString(text[kept:])
	return redacted.String()
}
