package chainlib

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// restUntypedReplyContentType is the Content-Type the REST listener sends with a node's reply whose
// headers name none, read off the body: application/json for any valid JSON value (an object, an
// array, a string, a number, true, false or null), text/plain for any other valid UTF-8,
// application/octet-stream for bytes that are not UTF-8, and none ("") for an empty body. A REST
// node may answer one path with JSON and the next with a bare hash, a status word or a binary
// chunk, all without a Content-Type, so no single type fits a chain or a collection.
//
// UTF-8 is checked first: encoding/json accepts a string that is not UTF-8, and both text types
// are sent as charset=utf-8. A byte order mark may precede the JSON, as the reading of a REST 2xx
// allows it (rpcInterfaceMessages.RestMessage.IsNotTheNodesAnswer).
func restUntypedReplyContentType(body []byte) string {
	switch {
	case len(body) == 0:
		return ""
	case !utf8.Valid(body):
		return fiber.MIMEOctetStream
	case json.Valid(rpcInterfaceMessages.TrimUTF8BOM(body)):
		return fiber.MIMEApplicationJSONCharsetUTF8
	default:
		return fiber.MIMETextPlainCharsetUTF8
	}
}

// replyNamesHeader reports whether metadata, a reply's headers, carry name with a value.
func replyNamesHeader(metadata []pairingtypes.Metadata, name string) bool {
	for _, header := range metadata {
		if header.Value != "" && strings.EqualFold(header.Name, name) {
			return true
		}
	}
	return false
}

// replyIsEncoded reports whether metadata, a reply's headers, say its body is encoded: a
// Content-Encoding with a value other than identity, the name of no encoding at all (RFC 9110
// section 12.5.3), which some nodes send with a body they left as it is.
func replyIsEncoded(metadata []pairingtypes.Metadata) bool {
	for _, header := range metadata {
		if !strings.EqualFold(header.Name, fiber.HeaderContentEncoding) {
			continue
		}
		if coding := strings.TrimSpace(header.Value); coding != "" && !strings.EqualFold(coding, "identity") {
			return true
		}
	}
	return false
}

// withoutHeader is metadata without the headers named name: metadata itself when it holds none.
func withoutHeader(metadata []pairingtypes.Metadata, name string) []pairingtypes.Metadata {
	named := func(header pairingtypes.Metadata) bool { return strings.EqualFold(header.Name, name) }
	if !slices.ContainsFunc(metadata, named) {
		return metadata
	}
	kept := make([]pairingtypes.Metadata, 0, len(metadata)-1)
	for _, header := range metadata {
		if !named(header) {
			kept = append(kept, header)
		}
	}
	return kept
}

// labelUntypedReply sets the Content-Type of a node's reply, body, on a listener that reads it off
// the body (httpRelaySpec.untypedReplyContentType), when the reply's own headers, metadata, name
// none. It returns the headers to send with the reply and whether it decided the type. A reply that
// names its type keeps it, and its body is not read: most nodes name one, so the reading costs only
// the replies that need it. A reply whose headers say it is encoded (replyIsEncoded) is not read
// either: its bytes are not the body's, so the type is left as the listener sends it.
//
// A Content-Type with no value names no type. The reply is labelled, and the headers returned leave
// that one out: written after the label, it puts the web framework's text/plain in its place.
func labelUntypedReply(fiberCtx *fiber.Ctx, untyped func(body []byte) string, metadata []pairingtypes.Metadata, body []byte) (headers []pairingtypes.Metadata, decided bool) {
	if untyped == nil || replyNamesHeader(metadata, fiber.HeaderContentType) || replyIsEncoded(metadata) {
		return metadata, false
	}
	if contentType := untyped(body); contentType != "" {
		fiberCtx.Set(fiber.HeaderContentType, contentType)
	} else {
		// An empty body: with the listener's own type removed the reply carries none.
		fiberCtx.Response().Header.Del(fiber.HeaderContentType)
	}
	return withoutHeader(metadata, fiber.HeaderContentType), true
}
