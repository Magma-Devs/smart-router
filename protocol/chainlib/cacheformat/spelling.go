package cacheformat

import (
	"bytes"
	"slices"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// Spelling is a set of the ways a request is written that give it a cache key of its own, though
// the plain way of writing it asks the same question. ReadSpelling finds them so they can be
// counted. None of them is part of the key RequestForKey gives.
type Spelling uint8

const (
	// SpellingEVMHexCase: an eth_, debug_ or trace_ call whose params hold a string value of 0x
	// and hex digits with a digit in upper case. Hex digits decode alike in either case.
	SpellingEVMHexCase Spelling = 1 << iota
	// SpellingJSONRPCEmptyParams: a call written with "params":[], which JSON-RPC 2.0 lets it
	// leave out.
	SpellingJSONRPCEmptyParams
	// SpellingRESTQuery: a REST url whose query restQuery writes another way.
	SpellingRESTQuery
	// SpellingEVMHexPrefix: an eth_, debug_ or trace_ call whose params hold a string value of
	// 0X and hex digits.
	SpellingEVMHexPrefix
	// SpellingEVMHexLeadingZero: an eth_, debug_ or trace_ call whose params hold a hex string
	// value of 2 to hexQuantityDigits digits that starts with a zero. It goes by the shape, so it
	// takes in a quantity written with a leading zero and bytes that short, a selector among them.
	SpellingEVMHexLeadingZero
	// SpellingJSONRPCNullParams: a call written with "params":null.
	SpellingJSONRPCNullParams
	// SpellingJSONStringEscape: a JSON request with a string value that holds an escape its
	// writer had no need of (needlessEscape).
	SpellingJSONStringEscape

	// SpellingCandidates are the spellings the protocol reads as it reads the plain way:
	// ReadSpelling writes the plain way in their place. The others are counted and left as
	// written: a node can refuse one where it takes the plain way.
	SpellingCandidates = SpellingEVMHexCase | SpellingJSONRPCEmptyParams | SpellingRESTQuery
)

// hexQuantityDigits is the most hex digits a 64-bit quantity takes. A longer hex string is an
// address, a hash or call data, where a leading zero is part of the value.
const hexQuantityDigits = 16

// ReadSpelling reads how a request is spelled, from the bytes RequestForKey takes and the
// request's url. It returns the spellings found, and the bytes and url the cache key would be
// computed over with the plain way written in place of each of SpellingCandidates: where found
// holds none of those, they are RequestForKey's bytes and the url as it is.
//
// A JSON request the canonical layout refuses is read as plain, because a text that cannot be
// laid out one way cannot be read one way. Neither data nor url is written to.
func ReadSpelling(apiInterface string, data []byte, url string) (found Spelling, plainData []byte, plainURL string) {
	switch apiInterface {
	case spectypes.APIInterfaceRest:
		if plain := restQuery(url); plain != url {
			return SpellingRESTQuery, data, plain
		}
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		// The canonical text is a copy of its own, so the calls are read and rewritten in place.
		canonical, ok := CanonicalJSON(data)
		if !ok {
			break
		}
		if needlessEscape(canonical) {
			found = SpellingJSONStringEscape
		}
		plain, calls := readCalls(canonical, apiInterface == spectypes.APIInterfaceJsonRPC)
		return found | calls, plain, url
	}
	return 0, data, url
}

// callParts is where a call object's method and params are, as offsets into the canonical text.
type callParts struct {
	end                       int // just past the object's closing brace
	methodStart, methodEnd    int // the value of "method": empty when the call has none
	paramsName                int // the opening quote of the name "params"
	paramsStart, paramsEnd    int // the value of "params"
	hasParams                 bool
	paramsFirst, paramsIsLast bool // whether a comma follows or leads the params member
}

// readCall reads the members of the canonical object that starts at pos. Only a member named
// exactly method or params counts: a canonical object holds no two names equal but for case,
// so each is found at most once, and Method or PARAMS is another member.
func readCall(in []byte, pos int) callParts {
	var c callParts
	first := true
	pos++
	for in[pos] != '}' {
		nameStart := pos
		nameEnd := skipString(in, pos)
		valueStart := nameEnd + 1 // past the colon
		valueEnd := skipValue(in, valueStart)
		switch string(in[nameStart+1 : nameEnd-1]) {
		case "method":
			c.methodStart, c.methodEnd = valueStart, valueEnd
		case "params":
			c.hasParams, c.paramsName, c.paramsStart, c.paramsEnd = true, nameStart, valueStart, valueEnd
			c.paramsFirst, c.paramsIsLast = first, in[valueEnd] == '}'
		}
		pos = valueEnd
		if in[pos] == ',' {
			pos++
		}
		first = false
	}
	c.end = pos + 1
	return c
}

// isCalls reports whether a canonical text is one call object or a batch of them. A batch
// with no element, or with an element that is not an object, is not a request that is read.
func isCalls(in []byte) bool {
	if in[0] == '{' {
		return true
	}
	if in[0] != '[' {
		return false
	}
	for pos := 1; ; pos++ {
		if in[pos] != '{' {
			return false
		}
		pos = skipValue(in, pos)
		if in[pos] == ']' {
			return true
		}
	}
}

// readCalls reads each call of a canonical text by its own method and params, and writes the
// plain way in place: the caller owns the bytes, and the result is a prefix of them. An empty
// params list is cut, and on an EVM method, where evm allows it, hex digits are lower-cased.
func readCalls(in []byte, evm bool) ([]byte, Spelling) {
	if !isCalls(in) {
		return in, 0
	}
	var found Spelling
	batch := in[0] == '['
	pos := 0
	if batch {
		pos = 1
	}
	// Bytes before read are settled; they sit at write once a params member has been cut.
	write, read := 0, 0
	for {
		c := readCall(in, pos)
		if c.hasParams {
			switch params := in[c.paramsStart:c.paramsEnd]; {
			case string(params) == "[]":
				found |= SpellingJSONRPCEmptyParams
				from, to := c.paramsName, c.paramsEnd
				switch {
				case !c.paramsIsLast:
					to++ // the comma that follows
				case !c.paramsFirst:
					from-- // the comma that leads
				}
				write += copy(in[write:], in[read:from])
				read = to
			case string(params) == "null":
				found |= SpellingJSONRPCNullParams
			case evm && evmMethod(in[c.methodStart:c.methodEnd]):
				found |= readHexValues(in, c.paramsStart, c.paramsEnd)
			}
		}
		pos = c.end
		if !batch || in[pos] != ',' {
			break
		}
		pos++
	}
	write += copy(in[write:], in[read:])
	return in[:write], found
}

// evmMethod reports whether a method value, quotes included, names a call of the eth_, debug_
// or trace_ families, the ones whose hex strings read the same in either letter case.
func evmMethod(method []byte) bool {
	return bytes.HasPrefix(method, []byte(`"eth_`)) || bytes.HasPrefix(method, []byte(`"debug_`)) || bytes.HasPrefix(method, []byte(`"trace_`))
}

// readHexValues reads every string value in in[start:end], the params of an EVM call. A member
// name is not a value. A string with an escape, or with any character that is not a hex digit
// after its prefix, is not a hex string: no string is decoded.
func readHexValues(in []byte, start, end int) Spelling {
	var found Spelling
	for i := start; i < end; i++ {
		if in[i] != '"' {
			continue
		}
		stringEnd := skipString(in, i)
		if in[stringEnd] != ':' {
			found |= readHexString(in[i+1 : stringEnd-1])
		}
		i = stringEnd - 1
	}
	return found
}

// readHexString reads one string, without its quotes, that is 0x or 0X and then hex digits
// only, and lower-cases in place the digits of one that starts 0x. A 0X string keeps its digits:
// its prefix is a spelling nodes disagree on, and it stays apart whatever the digits are.
func readHexString(s []byte) Spelling {
	if len(s) < 3 || s[0] != '0' || (s[1] != 'x' && s[1] != 'X') {
		return 0
	}
	digits := s[2:]
	upper := false
	for _, b := range digits {
		if !isHexDigit(b) {
			return 0
		}
		upper = upper || ('A' <= b && b <= 'F')
	}
	var found Spelling
	switch {
	case s[1] == 'X':
		found = SpellingEVMHexPrefix
	case upper:
		found = SpellingEVMHexCase
		for i := range digits {
			digits[i] = lower(digits[i])
		}
	}
	if digits[0] == '0' && len(digits) > 1 && len(digits) <= hexQuantityDigits {
		found |= SpellingEVMHexLeadingZero
	}
	return found
}

func isHexDigit(b byte) bool {
	return '0' <= b && b <= '9' || 'a' <= b && b <= 'f' || 'A' <= b && b <= 'F'
}

// needlessEscape reports whether a canonical text holds an escape its writer had no need of: any
// but \" and \\, the short form of a control character, and the lower-case \u00XX of a control
// character that has no short form. A canonical text has no escape in a member name, so every
// backslash sits in a string value.
func needlessEscape(in []byte) bool {
	batch := len(in) > 0 && in[0] == '['
	for i := 0; ; {
		next := bytes.IndexByte(in[i:], '\\')
		if next < 0 {
			return false
		}
		i += next + 1 // the character after the backslash
		switch in[i] {
		case '"', '\\', 'b', 'f', 'n', 'r', 't':
			i++
		case 'u':
			if !neededUnicodeEscape(string(in[i+1:i+5]), batch) {
				return true
			}
			i += 5
		default:
			return true
		}
	}
}

// neededUnicodeEscape reports whether the four hex digits of a \u escape are the plain way to
// write its character. In a batch that takes in <, >, &, U+2028 and U+2029: the id strip writes
// a batch through encoding/json, which writes each of those five characters as this escape, so
// in the key of a batch the escape is what the character itself is keyed as.
func neededUnicodeEscape(digits string, batch bool) bool {
	switch digits {
	case "0008", "0009", "000a", "000c", "000d":
		return false // these have a short form
	case "003c", "003e", "0026", "2028", "2029":
		return batch
	}
	return digits[:2] == "00" && (digits[2] == '0' || digits[2] == '1') && lower(digits[3]) == digits[3]
}

// restQuery returns a REST url with its query in one spelling: the hex digits of each valid
// percent-escape in upper case, and the pairs in the order of their names. Nothing is decoded,
// the path is left as written, and pairs of one name keep the order they came in, which is
// the order a node reads a repeated parameter in.
//
// The url is left as written when its query cannot be split into pairs one way only: it holds
// a "#" or a ";", or an empty pair. The escapes are still spelled but the pairs keep their
// order when a name holds a "%", a space or a byte outside printable ASCII: two such names
// can be one name to a node, and a sort by the written name would then move one past the
// other. A "+" is a character of the name like any other: the names it could be one name
// with, "a%20b" and "a b" for "a+b", are names that already keep the order.
func restQuery(url string) string {
	mark := strings.IndexByte(url, '?')
	if mark < 0 {
		return url
	}
	query := url[mark+1:]
	if strings.ContainsAny(query, "#;") {
		return url
	}
	sortable := true
	for i, start := 0, 0; i <= len(query); i++ {
		if i < len(query) && query[i] != '&' {
			continue
		}
		if i == start {
			return url // an empty pair, or no query after the "?"
		}
		if sortable && !plainQueryName(queryName(query[start:i])) {
			sortable = false
		}
		start = i + 1
	}
	spelled := upperEscapes(query)
	if !sortable {
		if spelled == query {
			return url
		}
		return url[:mark+1] + spelled
	}
	split := strings.Split(spelled, "&")
	if slices.IsSortedFunc(split, compareQueryPairs) {
		if spelled == query {
			return url
		}
		return url[:mark+1] + spelled
	}
	slices.SortStableFunc(split, compareQueryPairs)
	return url[:mark+1] + strings.Join(split, "&")
}

// queryName returns the name of a query pair: what is written before its first "=".
func queryName(pair string) string {
	if eq := strings.IndexByte(pair, '='); eq >= 0 {
		return pair[:eq]
	}
	return pair
}

// plainQueryName reports whether a name is one a node can take only one way: printable ASCII
// with no escape and no space.
func plainQueryName(name string) bool {
	for i := 0; i < len(name); i++ {
		if b := name[i]; b <= 0x20 || b > 0x7e || b == '%' {
			return false
		}
	}
	return true
}

// compareQueryPairs orders two pairs by name without regard to case, so that names a node may
// read as one name compare equal and a stable sort keeps them in the order they came in.
func compareQueryPairs(a, b string) int {
	return compareNames([]byte(queryName(a)), []byte(queryName(b)))
}

// upperEscapes upper-cases the two hex digits of every valid percent-escape. A "%" that two
// hex digits do not follow is left as written.
func upperEscapes(query string) string {
	var out []byte
	for i := 0; i+2 < len(query); i++ {
		if query[i] != '%' || !isHexDigit(query[i+1]) || !isHexDigit(query[i+2]) {
			continue
		}
		for j := i + 1; j <= i+2; j++ {
			if b := query[j]; 'a' <= b && b <= 'f' {
				if out == nil {
					out = []byte(query)
				}
				out[j] = b - 'a' + 'A'
			}
		}
	}
	if out == nil {
		return query
	}
	return string(out)
}
