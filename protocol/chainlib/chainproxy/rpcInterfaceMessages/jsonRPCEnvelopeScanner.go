package rpcInterfaceMessages

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

// jsonrpcScanResult holds presence flags and byte ranges for the top-level
// "error" and "result" fields of a JSON-RPC envelope. Byte slices are
// sub-slices of the input data — no copying — and are valid only as long
// as the caller retains a reference to that data.
type jsonrpcScanResult struct {
	hasError    bool
	errorBytes  []byte
	hasResult   bool
	resultBytes []byte
}

// scanJsonrpcEnvelope walks data as a single JSON object and records the
// presence and byte range of the top-level "error" and "result" fields.
// Other keys are skipped without allocation. The walk is depth-aware and
// string-aware: braces inside string values do not affect nesting.
//
// Returns a non-nil error when the input is not a syntactically well-formed
// JSON object (truncated bytes, top-level array/scalar, structural break), or
// holds anything but whitespace after it (expectEndOfInput).
// Keys are matched by literal byte comparison against the raw bytes inside
// the quotes — JSON-escape-encoded spellings of the same key (e.g. the
// "result" key written with each character as a six-byte hex escape) are
// spec-legal but will not be recognized. No production upstream is known
// to emit them.
func scanJsonrpcEnvelope(data []byte) (jsonrpcScanResult, error) {
	res, end, err := scanJsonrpcEnvelopePrefix(data)
	if err != nil {
		return res, err
	}
	return res, expectEndOfInput(data, end)
}

// expectEndOfInput returns an error when data holds anything but whitespace from pos on. A reply
// is one JSON value, so a body that goes on after it (a page a proxy appended, a second value) is
// not a reply, whatever its first value says. The sender's json.Valid refuses such a body under a
// 2xx status only; this is the rule on every status (MAG-5819).
func expectEndOfInput(data []byte, pos int) error {
	pos = SkipJSONWhitespace(data, pos)
	if pos < len(data) {
		return fmt.Errorf("expected end of input at position %d, got %q", pos, data[pos])
	}
	return nil
}

// scanJsonrpcEnvelopePrefix is scanJsonrpcEnvelope for an object that data starts with and may
// run past: it also returns the index just past the object's closing brace. A batch walk scans
// each element with it in place, so the element's end comes from the same pass that reads its
// "error" and "result" (MAG-5810). Positions in its errors count from the start of data.
func scanJsonrpcEnvelopePrefix(data []byte) (res jsonrpcScanResult, end int, err error) {
	pos := SkipJSONWhitespace(data, 0)
	if pos >= len(data) {
		return res, 0, errors.New("empty input")
	}
	if data[pos] != '{' {
		return res, 0, fmt.Errorf("expected '{' at position %d, got %q", pos, data[pos])
	}
	pos++
	pos = SkipJSONWhitespace(data, pos)
	if pos < len(data) && data[pos] == '}' {
		return res, pos + 1, nil
	}
	for {
		if pos >= len(data) {
			return res, 0, errors.New("truncated: expected key")
		}
		if data[pos] != '"' {
			return res, 0, fmt.Errorf("expected string key at position %d, got %q", pos, data[pos])
		}
		keyStart := pos + 1
		keyEnd, next, err := scanString(data, pos)
		if err != nil {
			return res, 0, fmt.Errorf("key: %w", err)
		}
		pos = next
		pos = SkipJSONWhitespace(data, pos)
		if pos >= len(data) || data[pos] != ':' {
			return res, 0, fmt.Errorf("expected ':' at position %d", pos)
		}
		pos++
		pos = SkipJSONWhitespace(data, pos)
		valueStart := pos
		valueEnd, err := skipValue(data, pos)
		if err != nil {
			return res, 0, fmt.Errorf("value: %w", err)
		}
		key := data[keyStart:keyEnd]
		// The string(key) == "literal" pattern is optimized to a direct
		// comparison without allocation by the Go compiler.
		if string(key) == "error" {
			res.hasError = true
			res.errorBytes = data[valueStart:valueEnd]
		} else if string(key) == "result" {
			res.hasResult = true
			res.resultBytes = data[valueStart:valueEnd]
		}
		pos = SkipJSONWhitespace(data, valueEnd)
		if pos >= len(data) {
			return res, 0, errors.New("truncated: expected ',' or '}'")
		}
		if data[pos] == '}' {
			return res, pos + 1, nil
		}
		if data[pos] != ',' {
			return res, 0, fmt.Errorf("expected ',' or '}' at position %d, got %q", pos, data[pos])
		}
		pos++
		pos = SkipJSONWhitespace(data, pos)
	}
}

// scanJsonrpcBatchEnvelopes walks data as a JSON array and invokes fn once for each element with
// the element's envelope scan, the error of that scan, and the element's bytes (a sub-slice of
// data). If fn returns false, iteration stops and the walk returns nil: the rest of the array and
// the bytes after it are not read, so a caller that stops early gets no verdict on them.
//
// An element is read once: its envelope scan also finds where it ends. Only an element the scan
// refuses (not an object, or broken inside) is walked a second time, to find its end by its
// brackets, and fn then gets the scan's error for it.
//
// Returns a non-nil error when data is not a syntactically well-formed JSON array, or holds
// anything but whitespace after it (expectEndOfInput). Every element is handed to fn before the
// bytes after the array are read.
func scanJsonrpcBatchEnvelopes(data []byte, fn func(scan jsonrpcScanResult, scanErr error, element []byte) bool) error {
	pos := SkipJSONWhitespace(data, 0)
	if pos >= len(data) {
		return errors.New("empty input")
	}
	if data[pos] != '[' {
		return fmt.Errorf("expected '[' at position %d, got %q", pos, data[pos])
	}
	pos++
	pos = SkipJSONWhitespace(data, pos)
	if pos < len(data) && data[pos] == ']' {
		return expectEndOfInput(data, pos+1)
	}
	for {
		if pos >= len(data) {
			return errors.New("truncated: expected element")
		}
		elementStart := pos
		scan, length, scanErr := scanJsonrpcEnvelopePrefix(data[pos:])
		elementEnd := pos + length
		if scanErr != nil {
			var err error
			elementEnd, err = skipValue(data, pos)
			if err != nil {
				return fmt.Errorf("element: %w", err)
			}
			scan = jsonrpcScanResult{}
		}
		if !fn(scan, scanErr, data[elementStart:elementEnd]) {
			return nil
		}
		pos = SkipJSONWhitespace(data, elementEnd)
		if pos >= len(data) {
			return errors.New("truncated: expected ',' or ']'")
		}
		if data[pos] == ']' {
			return expectEndOfInput(data, pos+1)
		}
		if data[pos] != ',' {
			return fmt.Errorf("expected ',' or ']' at position %d, got %q", pos, data[pos])
		}
		pos++
		pos = SkipJSONWhitespace(data, pos)
	}
}

// IsJsonrpcReply reports whether data is a JSON-RPC reply: an object whose "error" is an error
// object or that carries a "result", or a non-empty batch of only such objects. A JSON-RPC node
// answers in JSON-RPC, so a body that is not one (a gateway's HTML page, an empty body, plain
// text, {}, {"error":"invalid api key"}, a reply followed by other bytes) is not the node's answer,
// whatever the router read it as (MAG-5072).
func IsJsonrpcReply(data []byte) bool {
	if scan, err := scanJsonrpcEnvelope(data); err == nil {
		return carriesJsonrpcAnswer(scan)
	}
	replies := 0
	err := scanJsonrpcBatchEnvelopes(data, func(scan jsonrpcScanResult, err error, _ []byte) bool {
		if err != nil || !carriesJsonrpcAnswer(scan) {
			replies = -1
			return false
		}
		replies++
		return true
	})
	return err == nil && replies > 0
}

// IsJsonrpcErrorReply reports whether data is a JSON-RPC reply (IsJsonrpcReply) that carries an
// error object: a single error reply, or a batch of replies of which at least one is an error. It is
// the node's own JSON-RPC error document, which a read's fault is held on until another provider
// answers the same request (rpcsmartrouter, readFaultHolder). A body that is not a JSON-RPC reply
// (a page, an empty or text body, a string error) and a reply that carries only results are not.
func IsJsonrpcErrorReply(data []byte) bool {
	if scan, err := scanJsonrpcEnvelope(data); err == nil {
		return carriesJsonrpcAnswer(scan) && carriesJsonrpcErrorObject(scan)
	}
	replies, errorReplies := 0, 0
	err := scanJsonrpcBatchEnvelopes(data, func(scan jsonrpcScanResult, err error, _ []byte) bool {
		if err != nil || !carriesJsonrpcAnswer(scan) {
			replies = -1
			return false
		}
		replies++
		if carriesJsonrpcErrorObject(scan) {
			errorReplies++
		}
		return true
	})
	return err == nil && replies > 0 && errorReplies > 0
}

// carriesJsonrpcErrorObject reports whether a scanned object's error member is an error object. A
// null error reads as absent, as checkJsonrpcEnvelope reads it.
func carriesJsonrpcErrorObject(scan jsonrpcScanResult) bool {
	return scan.hasError && len(scan.errorBytes) > 0 && scan.errorBytes[0] == '{'
}

// carriesJsonrpcAnswer reports whether a scanned object answers in JSON-RPC: its error is an
// error object, or it has no error and carries a result. JSON-RPC requires the error member to be
// an object, so a string error, the shape a vendor's gateway refuses with, is not the node's
// answer. A null error reads as absent, as checkJsonrpcEnvelope reads it.
func carriesJsonrpcAnswer(scan jsonrpcScanResult) bool {
	if scan.hasError && !isJSONNull(scan.errorBytes) {
		return len(scan.errorBytes) > 0 && scan.errorBytes[0] == '{'
	}
	return scan.hasResult
}

// SkipJSONWhitespace returns the index of the first byte at or after pos that is not JSON
// whitespace. Shared with the router's own top-level JSON scanners.
func SkipJSONWhitespace(data []byte, pos int) int {
	for pos < len(data) {
		switch data[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

// SkipJSONValue consumes one JSON value starting at data[pos], with leading whitespace already
// skipped, and returns the index just past it. Shared with the router's own top-level JSON scanners,
// beside SkipJSONWhitespace, so a batch reply can be walked element by element without a decode.
func SkipJSONValue(data []byte, pos int) (int, error) {
	return skipValue(data, pos)
}

// scanString consumes a JSON string starting at data[pos] (which must be
// '"'). Returns the index of the closing quote (= end of string content)
// and the index just past the closing quote (= start of the next token).
func scanString(data []byte, pos int) (contentEnd int, tokenEnd int, err error) {
	if pos >= len(data) || data[pos] != '"' {
		return 0, 0, fmt.Errorf("expected '\"' at position %d", pos)
	}
	i := pos + 1
	for i < len(data) {
		// Eight bytes with no quote and no backslash are stepped over at once.
		if i+8 <= len(data) {
			word := binary.LittleEndian.Uint64(data[i:])
			found := zeroBytes(word^everyByteQuote) | zeroBytes(word^everyByteBackslash)
			if found == 0 {
				i += 8
				continue
			}
			i += bits.TrailingZeros64(found) / 8
		}
		switch data[i] {
		case '"':
			return i, i + 1, nil
		case '\\':
			if i+1 >= len(data) {
				return 0, 0, errors.New("truncated escape sequence")
			}
			esc := data[i+1]
			switch esc {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i += 2
			case 'u':
				if i+6 > len(data) {
					return 0, 0, errors.New("truncated \\u escape")
				}
				i += 6
			default:
				return 0, 0, fmt.Errorf("invalid escape \\%c at position %d", esc, i+1)
			}
		default:
			i++
		}
	}
	return 0, 0, errors.New("truncated string")
}

const (
	everyByteQuote     = 0x0101010101010101 * uint64('"')
	everyByteBackslash = 0x0101010101010101 * uint64('\\')
)

// zeroBytes sets the top bit of the lowest byte of word that is zero, and is 0 when no byte is zero.
// A bit above the lowest one set may be wrong, so only the lowest says anything.
func zeroBytes(word uint64) uint64 {
	return (word - 0x0101010101010101) &^ word & 0x8080808080808080
}

// skipValue consumes one JSON value starting at data[pos] (with leading
// whitespace already stripped by the caller) and returns the index just
// past it.
func skipValue(data []byte, pos int) (int, error) {
	if pos >= len(data) {
		return 0, errors.New("truncated value")
	}
	b := data[pos]
	switch {
	case b == '"':
		_, end, err := scanString(data, pos)
		return end, err
	case b == '{' || b == '[':
		return skipContainer(data, pos)
	case b == 't':
		return skipLiteral(data, pos, "true")
	case b == 'f':
		return skipLiteral(data, pos, "false")
	case b == 'n':
		return skipLiteral(data, pos, "null")
	case b == '-' || (b >= '0' && b <= '9'):
		return skipNumber(data, pos), nil
	default:
		return 0, fmt.Errorf("unexpected byte %q at position %d", b, pos)
	}
}

// skipContainer consumes an object or array starting at data[pos] (which
// must be '{' or '[') and returns the index just past the matching close.
// Walks once, tracking depth and respecting string literals so braces
// inside strings do not affect nesting.
func skipContainer(data []byte, pos int) (int, error) {
	if pos >= len(data) {
		return 0, errors.New("truncated container")
	}
	opener := data[pos]
	var closer byte
	switch opener {
	case '{':
		closer = '}'
	case '[':
		closer = ']'
	default:
		return 0, fmt.Errorf("expected '{' or '[' at position %d", pos)
	}
	depth := 1
	i := pos + 1
	for i < len(data) {
		switch data[i] {
		case '"':
			_, end, err := scanString(data, i)
			if err != nil {
				return 0, err
			}
			i = end
		case '{', '[':
			depth++
			i++
		case '}', ']':
			b := data[i]
			depth--
			i++
			if depth == 0 {
				if b != closer {
					return 0, fmt.Errorf("mismatched bracket at position %d", i-1)
				}
				return i, nil
			}
		default:
			i++
		}
	}
	return 0, errors.New("truncated container")
}

func skipLiteral(data []byte, pos int, lit string) (int, error) {
	end := pos + len(lit)
	if end > len(data) || string(data[pos:end]) != lit {
		return 0, fmt.Errorf("expected literal %q at position %d", lit, pos)
	}
	return end, nil
}

// skipNumber consumes a JSON number starting at data[pos] and returns the
// index just past it. Does not strictly validate structure — malformed
// numbers will be caught later when the value is actually decoded.
func skipNumber(data []byte, pos int) int {
	i := pos
	for i < len(data) {
		b := data[i]
		if (b >= '0' && b <= '9') || b == '-' || b == '+' || b == '.' || b == 'e' || b == 'E' {
			i++
			continue
		}
		break
	}
	return i
}
