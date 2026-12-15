package chainlib

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// requestBodyRoute is what the route behind decodeRequestBody read.
type requestBodyRoute struct {
	called bool
	// reads are two Body() reads, as a REST PUT or PATCH and the failed relay reply read the body again.
	reads []string
	// encoding and length are the request's Content-Encoding and Content-Length when the route ran.
	encoding string
	length   int
}

// requestBodyDecodeApp is a listener app from createAndSetupBaseAppListener, with fiber's error handler
// as every listener has it, whose route POST / records what it read.
func requestBodyDecodeApp(t *testing.T) (*fiber.App, *requestBodyRoute) {
	t.Helper()
	app := createAndSetupBaseAppListener(common.ConsumerCmdFlags{}, "/health", alwaysHealthyReporter{}, false, false)
	route := &requestBodyRoute{}
	app.Post("/", func(c *fiber.Ctx) error {
		route.called = true
		route.reads = []string{string(c.Body()), string(c.Body())}
		route.encoding = string(c.Request().Header.Peek(fiber.HeaderContentEncoding))
		route.length = c.Request().Header.ContentLength()
		return c.SendStatus(http.StatusOK)
	})
	return app, route
}

// testApp sends req to app and returns the reply's status, header and body.
func testApp(t *testing.T, app *fiber.App, req *http.Request) (int, http.Header, []byte) {
	t.Helper()
	resp, err := app.Test(req, -1)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, body
}

// postEncoded is POST / with body and one Content-Encoding line for each of encodings.
func postEncoded(body []byte, encodings ...string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
	for _, encoding := range encodings {
		req.Header.Add(fiber.HeaderContentEncoding, encoding)
	}
	return req
}

func gzipped(data []byte) []byte {
	return fasthttp.AppendGzipBytes(nil, data)
}

var requestBodyDecodePlain = []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`)

// A body in one coding the router decodes reaches the route decoded, on every read, with no
// Content-Encoding and the decoded length; a body in none reaches it as it came.
func TestDecodeRequestBody_TheRouteReadsTheDecodedBody(t *testing.T) {
	plain := requestBodyDecodePlain
	for _, tc := range []struct {
		name      string
		body      []byte
		encodings []string
		want      string
	}{
		{"gzip", gzipped(plain), []string{"gzip"}, string(plain)},
		{"deflate", fasthttp.AppendDeflateBytes(nil, plain), []string{"deflate"}, string(plain)},
		{"br", fasthttp.AppendBrotliBytes(nil, plain), []string{"br"}, string(plain)},
		{"x-gzip, gzip's other name", gzipped(plain), []string{"x-gzip"}, string(plain)},
		{"brotli, br's other name", fasthttp.AppendBrotliBytes(nil, plain), []string{"brotli"}, string(plain)},
		{"a coding in capitals", gzipped(plain), []string{"GZIP"}, string(plain)},
		{"identity", plain, []string{"identity"}, string(plain)},
		{"no Content-Encoding", plain, nil, string(plain)},
		{"no body", nil, []string{"gzip"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, route := requestBodyDecodeApp(t)
			status, _, body := testApp(t, app, postEncoded(tc.body, tc.encodings...))
			require.Equal(t, http.StatusOK, status, "body: %s", body)
			require.True(t, route.called)
			require.Equal(t, []string{tc.want, tc.want}, route.reads, "every read gets the decoded body")
			require.Empty(t, route.encoding, "the route sees no Content-Encoding")
			require.Equal(t, len(tc.want), route.length)
		})
	}
}

// The decoded body keeps to the listener's body limit: a body that decodes to the limit reaches the
// route, and one that decodes to a byte more is refused as a body over the limit is
// (fiber.ErrRequestEntityTooLarge, which fiber answers with 413), and the route never runs.
func TestDecodeRequestBody_TheDecodedBodyKeepsToTheBodyLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
	}{
		{"the default limit", fiber.DefaultBodyLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, route := requestBodyDecodeApp(t)
			status, _, body := testApp(t, app, postEncoded(gzipped(bytes.Repeat([]byte("a"), tc.limit)), "gzip"))
			require.Equal(t, http.StatusOK, status, "body: %s", body)
			require.Len(t, route.reads[0], tc.limit)

			app, route = requestBodyDecodeApp(t)
			status, _, body = testApp(t, app, postEncoded(gzipped(bytes.Repeat([]byte("a"), tc.limit+1)), "gzip"))
			require.Equal(t, http.StatusRequestEntityTooLarge, status, "body: %s", body)
			require.Equal(t, fiber.ErrRequestEntityTooLarge.Message, string(body))
			require.False(t, route.called, "the route never runs")
		})
	}
}

// What decodeRequestBody does not decode never reaches the route: more than one coding, on one line or
// two, and a coding the router does not decode get 415 with Accept-Encoding naming the codings it
// decodes; a body that does not decode, 400. fiber's error handler answers with the refusal's
// sentence, on every listener.
func TestDecodeRequestBody_RefusesWhatItDoesNotDecode(t *testing.T) {
	plain := requestBodyDecodePlain
	for _, tc := range []struct {
		name      string
		body      []byte
		encodings []string
		refusal   *fiber.Error
	}{
		{"two codings", gzipped(gzipped(plain)), []string{"gzip, gzip"}, errRequestBodyCodingUnsupported},
		{"two Content-Encoding lines", gzipped(gzipped(plain)), []string{"gzip", "gzip"}, errRequestBodyCodingUnsupported},
		{"a coding the router does not decode", plain, []string{"zstd"}, errRequestBodyCodingUnsupported},
		{"a body that does not decode", plain, []string{"gzip"}, errRequestBodyNotDecoded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, route := requestBodyDecodeApp(t)
			status, header, body := testApp(t, app, postEncoded(tc.body, tc.encodings...))
			require.Equal(t, tc.refusal.Code, status, "body: %s", body)
			require.Equal(t, tc.refusal.Message, string(body))
			if tc.refusal == errRequestBodyCodingUnsupported {
				require.Equal(t, "gzip, deflate, br", header.Get(fiber.HeaderAcceptEncoding))
			}
			require.False(t, route.called, "the route never runs")
		})
	}
}
