package routersession

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/valyala/fasthttp"
)

// errContentCodingNotDecoded is a content coding the router does not decode.
var errContentCodingNotDecoded = errors.New("content coding the router does not decode")

// maxDecodedBodyBytes bounds what the router decodes of a node's error body from its
// Content-Encoding. The bound covers the whole decode, across its codings: every coding's output
// counts against it, each coding decodes only what the codings decoded before it left, and a body
// whose decode runs past the bound is one the router cannot decode (the decoder stops one byte past
// what is left). However many codings a header names, one failed answer's decode produces no more
// than the bound. 1 MiB is far above the failed answers seen in production, a few KiB at most, and
// it holds a large batch's array of errors (a thousand elements of about 120 bytes); it is below
// the 4 MiB a listener decodes of a request's body (fiber.DefaultBodyLimit, chainlib's
// decodeRequestBody).
const maxDecodedBodyBytes = 1 << 20

// contentCodings is the content codings header's Content-Encoding names, in the order the upstream
// applied them: its lines read as one list (RFC 9110 5.3), each coding in lower case, identity and
// empty entries left out. Nil when it names none.
func contentCodings(header http.Header) []string {
	var codings []string
	for _, line := range header.Values("Content-Encoding") {
		for _, coding := range strings.Split(line, ",") {
			if coding = strings.ToLower(strings.TrimSpace(coding)); coding != "" && coding != "identity" {
				codings = append(codings, coding)
			}
		}
	}
	return codings
}

// decodeContentCodings is body decoded from codings, the coding applied last decoded first (RFC
// 9110 8.4). The router decodes the codings it reads in a request body (decodeRequestBody in
// chainlib), gzip (x-gzip), deflate and br (brotli), and zstd, each with the decoder the router
// already links: the web framework's. An empty body is empty in any coding. Any other coding, a body
// that does not decode as its coding says, and one whose decode runs past maxDecodedBodyBytes, is an
// error. The bound covers the whole decode, across its codings: each coding's output counts against
// it, and the next coding gets only what is left, its decoder stopping one byte past that.
func decodeContentCodings(body []byte, codings []string) ([]byte, error) {
	decoded := body
	// left is what the rest of the decode may still produce. The decoders read a limit of 0 as none,
	// so a coding with nothing left to produce is past the bound before it is decoded.
	left := maxDecodedBodyBytes
	for i := len(codings) - 1; i >= 0 && len(decoded) > 0; i-- {
		if left <= 0 {
			return nil, fmt.Errorf("decoding %s: %w", codings[i], fasthttp.ErrBodyTooLarge)
		}
		var err error
		switch codings[i] {
		case "gzip", "x-gzip":
			decoded, err = fasthttp.AppendGunzipBytesWithLimit(nil, decoded, left)
		case "deflate":
			decoded, err = fasthttp.AppendInflateBytesWithLimit(nil, decoded, left)
		case "br", "brotli":
			decoded, err = fasthttp.AppendUnbrotliBytesWithLimit(nil, decoded, left)
		case "zstd":
			decoded, err = fasthttp.AppendUnzstdBytesWithLimit(nil, decoded, left)
		default:
			err = errContentCodingNotDecoded
		}
		if err != nil {
			return nil, fmt.Errorf("decoding %s: %w", codings[i], err)
		}
		left -= len(decoded)
	}
	return decoded, nil
}

// nodeBodyReading is how the router reads a node's body sent under a Content-Encoding (rulebook
// Part I R-A, MAG-6466).
type nodeBodyReading int

const (
	// readInNoCoding: the header names no coding, or it names one the router does not decode on a body
	// that is valid JSON as it came, a body the node did not encode whatever its header says. The body
	// is read and masked as it came, and a reply forwards it with no Content-Encoding.
	readInNoCoding nodeBodyReading = iota
	// readDecoded: the body is decoded from the codings the header names.
	readDecoded
	// readNothing: the body cannot be read. It names a coding the router does not decode, or it does
	// not decode as its codings say, or its decode runs past maxDecodedBodyBytes.
	readNothing
)

// readNodeBody is a node's body as the router reads it, by its header's Content-Encoding: decoded
// from the codings the header names, or as it came when it names none. A coding the router does not
// know on a body that is valid JSON as it came is read as no coding (readInNoCoding), so the node's
// own JSON is not lost to a label. decoded is nil when the body cannot be read (readNothing).
func readNodeBody(header http.Header, body []byte) (decoded []byte, reading nodeBodyReading) {
	codings := contentCodings(header)
	if len(codings) == 0 {
		return body, readInNoCoding
	}
	decoded, err := decodeContentCodings(body, codings)
	switch {
	case err == nil:
		return decoded, readDecoded
	case errors.Is(err, errContentCodingNotDecoded) && json.Valid(body):
		return body, readInNoCoding
	}
	return nil, readNothing
}

// ReadDecodedUnder reports whether the router reads a node's answer under statusCode decoded from its
// content codings: a 429, or a 5xx other than a 501. A relay fails on those by their status, and the
// client then gets the answer from the failed-relay path, which reads it decoded (NewHTTPStatusError;
// the JSON-RPC sender fails a 501 that way too, before any reading here). Under any other status, a
// 4xx above all, the answer's reading decides whether the reply is served as the node's own, so it
// reads the bytes as they came, as before MAG-6466: every reading that decides which way a reply goes
// does.
func ReadDecodedUnder(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests ||
		(statusCode >= http.StatusInternalServerError && statusCode != http.StatusNotImplemented)
}

// ReadableBody is a node's answer under statusCode as the router reads it to classify it. Under a
// status ReadDecodedUnder names, it is body decoded from the codings header's Content-Encoding names,
// as NewHTTPStatusError reads the same answer, so the rows read the node's text and not its encoded
// bytes (rulebook Part I R-A, MAG-6466). Under any other status, and for a body the router cannot
// decode, it is body as it came, as before. decoded is set when readable was decoded from a coding.
//
// It is for the verdict alone: the reply keeps the bytes as they came.
func ReadableBody(statusCode int, header map[string][]string, body []byte) (readable []byte, decoded bool) {
	if !ReadDecodedUnder(statusCode) {
		return body, false
	}
	switch read, reading := readNodeBody(header, body); reading {
	case readDecoded:
		return read, true
	case readInNoCoding:
		return read, false
	}
	return body, false
}
