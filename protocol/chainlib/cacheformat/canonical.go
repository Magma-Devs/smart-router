package cacheformat

import (
	"encoding/json"
	"slices"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// canonicalMaxDepth is the deepest nesting of objects and arrays CanonicalJSON lays out.
// An object's members are found by skipping over each value, so a byte is read once per
// object around it; the limit bounds that work. A JSON-RPC request nests a handful of levels.
const canonicalMaxDepth = 16

// RequestForKey returns the request bytes the cache key is computed over. On the JSON
// interfaces that is the canonical layout of the request, so the same call laid out two ways
// has one key; a request with no canonical layout, and every other interface, keeps its bytes.
// It is for the key alone: the request sent to a node is never rewritten.
func RequestForKey(apiInterface string, data []byte) []byte {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		if canonical, ok := CanonicalJSON(data); ok {
			return canonical
		}
	}
	return data
}

// CanonicalJSON returns the one layout shared by every JSON text that holds the same tokens:
// no whitespace between tokens, and each object's members in the order of their names. Those
// are the two differences no JSON reader can see. Every token is copied as it was written, and
// an array keeps its order, so two texts get the same layout only when a reader would get the
// same value from both: 1 and 1.0 stay apart, and so do "0xAB" and "0xab".
//
// It reports false, and returns data untouched, for a text it will not reorder:
//   - one that is not valid JSON, or nests deeper than canonicalMaxDepth;
//   - an object with a member name that carries an escape or a byte outside printable ASCII,
//     because two such names can be one name to a reader;
//   - an object where two names are equal once case is ignored: a reader that takes the last
//     of them, or the first, reads a different value after a reorder.
func CanonicalJSON(data []byte) ([]byte, bool) {
	if !json.Valid(data) {
		return data, false
	}
	c := canonicalizer{in: data, out: make([]byte, 0, len(data))}
	if _, ok := c.value(skipSpace(data, 0), 0); !ok {
		return data, false
	}
	return c.out, true
}

type canonicalizer struct {
	in  []byte
	out []byte
}

// member is one "name": value pair of an object, as offsets into the input. The name
// includes its quotes.
type member struct {
	nameStart, nameEnd int
	valueStart         int
}

// name returns a member's name without its quotes.
func (c *canonicalizer) name(m member) []byte {
	return c.in[m.nameStart+1 : m.nameEnd-1]
}

// value appends the canonical layout of the value that starts at pos and returns the offset
// just past it. The input is valid JSON, so no bounds or grammar are checked again.
func (c *canonicalizer) value(pos, depth int) (int, bool) {
	switch c.in[pos] {
	case '{':
		return c.object(pos, depth)
	case '[':
		return c.array(pos, depth)
	default:
		end := skipValue(c.in, pos)
		c.out = append(c.out, c.in[pos:end]...)
		return end, true
	}
}

func (c *canonicalizer) array(pos, depth int) (int, bool) {
	if depth == canonicalMaxDepth {
		return 0, false
	}
	c.out = append(c.out, '[')
	pos = skipSpace(c.in, pos+1)
	for first := true; c.in[pos] != ']'; first = false {
		if !first {
			c.out = append(c.out, ',')
		}
		end, ok := c.value(pos, depth+1)
		if !ok {
			return 0, false
		}
		pos = skipSpace(c.in, end)
		if c.in[pos] == ',' {
			pos = skipSpace(c.in, pos+1)
		}
	}
	c.out = append(c.out, ']')
	return pos + 1, true
}

func (c *canonicalizer) object(pos, depth int) (int, bool) {
	if depth == canonicalMaxDepth {
		return 0, false
	}
	// Most objects of a request hold a few members; those stay in this frame.
	var few [8]member
	members := few[:0]
	pos = skipSpace(c.in, pos+1)
	for c.in[pos] != '}' {
		m := member{nameStart: pos, nameEnd: skipString(c.in, pos)}
		if !plainName(c.name(m)) {
			return 0, false
		}
		m.valueStart = skipSpace(c.in, skipSpace(c.in, m.nameEnd)+1) // past the colon
		members = append(members, m)
		pos = skipSpace(c.in, skipValue(c.in, m.valueStart))
		if c.in[pos] == ',' {
			pos = skipSpace(c.in, pos+1)
		}
	}
	end := pos + 1

	if len(members) > 1 {
		slices.SortFunc(members, func(a, b member) int {
			return compareNames(c.name(a), c.name(b))
		})
		for i := 1; i < len(members); i++ {
			if equalFold(c.name(members[i-1]), c.name(members[i])) {
				return 0, false
			}
		}
	}

	c.out = append(c.out, '{')
	for i, m := range members {
		if i > 0 {
			c.out = append(c.out, ',')
		}
		c.out = append(c.out, c.in[m.nameStart:m.nameEnd]...)
		c.out = append(c.out, ':')
		if _, ok := c.value(m.valueStart, depth+1); !ok {
			return 0, false
		}
	}
	c.out = append(c.out, '}')
	return end, true
}

// plainName reports whether a member name, without its quotes, is one a reader can take only
// one way: printable ASCII with no escape.
func plainName(name []byte) bool {
	for _, b := range name {
		if b < 0x20 || b > 0x7e || b == '\\' {
			return false
		}
	}
	return true
}

// compareNames orders two plain names without regard to case, a shorter name before a longer
// one it begins. Names equal under equalFold compare equal, so a sort leaves them next to each
// other.
func compareNames(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if x, y := lower(a[i]), lower(b[i]); x != y {
			return int(x) - int(y)
		}
	}
	return len(a) - len(b)
}

func equalFold(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if lower(a[i]) != lower(b[i]) {
			return false
		}
	}
	return true
}

func lower(b byte) byte {
	if 'A' <= b && b <= 'Z' {
		return b + 'a' - 'A'
	}
	return b
}

func skipSpace(in []byte, pos int) int {
	for pos < len(in) {
		switch in[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

// skipString returns the offset just past the string whose opening quote is at pos.
func skipString(in []byte, pos int) int {
	for i := pos + 1; ; i++ {
		switch in[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
}

// skipValue returns the offset just past the value that starts at pos.
func skipValue(in []byte, pos int) int {
	switch in[pos] {
	case '"':
		return skipString(in, pos)
	case '{', '[':
		depth := 0
		for i := pos; ; i++ {
			switch in[i] {
			case '"':
				i = skipString(in, i) - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
		}
	default: // a number, true, false or null
		for pos < len(in) {
			switch in[pos] {
			case ',', ']', '}', ' ', '\t', '\n', '\r':
				return pos
			}
			pos++
		}
		return pos
	}
}
