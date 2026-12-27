package chainlib

import (
	"errors"
	"strings"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// requestBodyCodings names the content codings decodeRequestBody decodes, as the Accept-Encoding of
// its 415 lists them.
const requestBodyCodings = "gzip, deflate, br"

var (
	// errRequestBodyCodingUnsupported refuses a request body sent in more than one content coding, or
	// in one the router does not decode: 415, in the listener's own reply.
	errRequestBodyCodingUnsupported = fiber.NewError(fiber.StatusUnsupportedMediaType, "The router reads a request body sent in one Content-Encoding: gzip, deflate or br.")
	// errRequestBodyNotDecoded refuses a request body that does not decode as its Content-Encoding
	// says: 400, in the listener's own reply.
	errRequestBodyNotDecoded = fiber.NewError(fiber.StatusBadRequest, "The request body could not be decoded as its Content-Encoding says.")
)

// decodeRequestBody is every HTTP listener's first middleware (createAndSetupBaseAppListener). A
// request body sent in a content coding is decoded here, once, within the listener's body limit, and
// the request goes on with the decoded body and no Content-Encoding: every Body() read after it, the
// relay's, a REST PUT or PATCH's second read and the failed relay reply's, gets the decoded body as
// it is.
//
//   - No Content-Encoding, only identity, or no body: the request goes on as it came, without the
//     Content-Encoding.
//   - One coding the router decodes, gzip, deflate or br, in any case: decoded. x-gzip is read as
//     gzip (RFC 9110 8.4.1.3), and brotli as br, as the framework's own Body() read both. A decoded
//     body over the body limit is refused as a body over the limit is (fiber.ErrRequestEntityTooLarge,
//     which each listener answers in its own reply), and a body that does not decode with 400.
//   - More than one coding, or any other: 415, with Accept-Encoding naming the codings the router
//     decodes.
func decodeRequestBody(c *fiber.Ctx) error {
	request := c.Request()
	values := request.Header.PeekAll(fiber.HeaderContentEncoding)
	if len(values) == 0 {
		return c.Next()
	}
	// The header's lines, each a comma-separated list, are one list (RFC 9110 5.3).
	var codings []string
	for _, value := range values {
		for _, coding := range strings.Split(string(value), ",") {
			if coding = strings.ToLower(strings.TrimSpace(coding)); coding != "" && coding != "identity" {
				codings = append(codings, coding)
			}
		}
	}
	if len(codings) == 0 || len(request.Body()) == 0 {
		request.Header.Del(fiber.HeaderContentEncoding)
		return c.Next()
	}
	if len(codings) > 1 {
		return refuseRequestBodyCoding(c)
	}
	limit := c.App().Config().BodyLimit
	if limit <= 0 {
		// As the server does: a limit of 0 would decode with none.
		limit = fiber.DefaultBodyLimit
	}
	var decoded []byte
	var err error
	switch codings[0] {
	case "gzip", "x-gzip":
		decoded, err = request.BodyGunzipWithLimit(limit)
	case "deflate":
		decoded, err = request.BodyInflateWithLimit(limit)
	case "br", "brotli":
		decoded, err = request.BodyUnbrotliWithLimit(limit)
	default:
		return refuseRequestBodyCoding(c)
	}
	switch {
	case errors.Is(err, fasthttp.ErrBodyTooLarge):
		return fiber.ErrRequestEntityTooLarge
	case err != nil:
		return errRequestBodyNotDecoded
	}
	request.SetBodyRaw(decoded)
	request.Header.Del(fiber.HeaderContentEncoding)
	request.Header.SetContentLength(len(decoded))
	return c.Next()
}

// refuseRequestBodyCoding refuses a request body in a coding decodeRequestBody does not decode, with
// Accept-Encoding naming the ones it does (RFC 9110 15.5.16).
func refuseRequestBodyCoding(c *fiber.Ctx) error {
	c.Set(fiber.HeaderAcceptEncoding, requestBodyCodings)
	return errRequestBodyCodingUnsupported
}

// requestBodyRefusal is decodeRequestBody's refusal err, when err is one: its status and sentence go
// into the listener's own reply.
func requestBodyRefusal(err error) (*fiber.Error, bool) {
	for _, refusal := range []*fiber.Error{errRequestBodyCodingUnsupported, errRequestBodyNotDecoded} {
		if errors.Is(err, refusal) {
			return refusal, true
		}
	}
	return nil, false
}
