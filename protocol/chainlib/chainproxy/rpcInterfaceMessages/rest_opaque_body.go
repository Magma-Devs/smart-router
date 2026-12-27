package rpcInterfaceMessages

import (
	"mime"
	"strconv"
	"strings"
	"unicode/utf8"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
)

// RESTBodyIsOpaque reports whether a REST request body is bytes no log line reads as text, so a line
// prints only its length (OpaqueBodyForLog): a body that is neither JSON nor a form (MAG-5256). Aptos
// takes a write as BCS (application/x.aptos.signed_transaction+bcs) and Cardano's submit API as raw
// CBOR (application/cbor), and neither redaction rule for text reads binary: the run rule
// (RedactRESTSignedBytes) reads base64 or hex, and value matching (restRequestSignedValues) reads JSON
// or a form.
//
// The Content-Type decides first: a JSON type (application/json, or a +json suffix), a form
// (application/x-www-form-urlencoded) or a text type (text/plain, the type a client sends when its
// caller chose none) is text, and every other type it names is opaque. Whatever the Content-Type
// says, or with none, a body that is not valid UTF-8 is opaque. An empty body is not.
func RESTBodyIsOpaque(contentType string, body []byte) bool {
	if len(body) == 0 {
		return false
	}
	if !utf8.Valid(body) {
		return true
	}
	if contentType == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	switch {
	case mediaType == "application/json", strings.HasSuffix(mediaType, "+json"),
		mediaType == "application/x-www-form-urlencoded", strings.HasPrefix(mediaType, "text/"):
		return false
	}
	return true
}

// OpaqueBodyForLog is what a log line prints for an opaque body of length bytes (RESTBodyIsOpaque):
// [REDACTED:<n>], the form the other redaction rules write.
func OpaqueBodyForLog(length int) string {
	return "[REDACTED:" + strconv.Itoa(length) + "]"
}

// RedactOpaqueBody takes an opaque request body (RESTBodyIsOpaque) out of text, a node's reply or a
// request a log line carries: the body whole, and each piece of it that reads as text, wherever text
// holds them, each replaced with [REDACTED:<n>]. A piece is a run of at least
// restSignedValueMinLength printable characters between bytes that are not (a byte that is not
// valid UTF-8, or a control character). A line can hold the body made valid UTF-8 first (relay_end's
// node_reason drops each invalid byte), which no longer holds the body whole but keeps each piece.
//
// The body and its pieces are found in one pass over text (redactValues, MAG-6270), each piece once
// however often the body repeats it, and places that overlap go under one marker: a piece inside the
// body goes with it, and no piece is read in a marker the redaction wrote. Searching for each piece
// in turn cost the number of pieces times the length of the text: a 4 MiB body of "AAAAAAAA\x00" over
// and over has 466,033 pieces. The values the configuration registered as secrets are withheld
// first (utils.RedactRegisteredSecrets), so that no piece taken out overlaps one.
func RedactOpaqueBody(text string, body []byte) string {
	if len(body) == 0 || text == "" {
		return text
	}
	text = utils.RedactRegisteredSecrets(text)
	whole := string(body)
	return redactValues(text, append(opaqueBodyPieces(whole), whole))
}

// opaqueBodyPieces is every run of body that reads as text (RedactOpaqueBody), in the order they come,
// a piece the same as the one before it once, with room for one more. Each is a slice of body.
func opaqueBodyPieces(body string) []string {
	count, previous := 0, ""
	eachOpaqueBodyPiece(body, func(piece string) {
		if piece != previous {
			count, previous = count+1, piece
		}
	})
	pieces := make([]string, 0, count+1)
	previous = ""
	eachOpaqueBodyPiece(body, func(piece string) {
		if piece != previous {
			pieces, previous = append(pieces, piece), piece
		}
	})
	return pieces
}

// eachOpaqueBodyPiece calls piece with every run of body that reads as text, in order.
func eachOpaqueBodyPiece(body string, piece func(string)) {
	start := -1
	end := func(at int) {
		if start >= 0 && utf8.RuneCountInString(body[start:at]) >= restSignedValueMinLength {
			piece(body[start:at])
		}
		start = -1
	}
	for at := 0; at < len(body); {
		r, size := rune(body[at]), 1
		if r >= utf8.RuneSelf {
			r, size = utf8.DecodeRuneInString(body[at:])
		}
		if (r == utf8.RuneError && size == 1) || r < 0x20 || r == 0x7f {
			end(at)
		} else if start < 0 {
			start = at
		}
		at += size
	}
	end(len(body))
}

// RESTContentType is the Content-Type among a request's headers, or "" when it carries none.
func RESTContentType(headers []pairingtypes.Metadata) string {
	for _, header := range headers {
		if strings.EqualFold(header.Name, "content-type") {
			return header.Value
		}
	}
	return ""
}
