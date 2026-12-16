package routersession

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// MAG-6466: a node's error body sent in a content coding is read decoded, so every reading of it
// (its classification, its records, its masking, its log excerpt) reads the node's text. The bytes
// as the node sent them and its Content-Encoding are kept for a reply that forwards them. A coding
// the router does not decode, a body that does not decode as its coding says, and one that decodes
// past the bound are bodies the router cannot read.
func TestNewHTTPStatusError_DecodesTheBodyFromItsContentEncoding(t *testing.T) {
	const text = `{"error":"node is syncing"}`
	brotli := func(body []byte) []byte { return fasthttp.AppendBrotliBytes(nil, body) }
	gzipped := func(body []byte) []byte { return fasthttp.AppendGzipBytes(nil, body) }
	bomb := gzipped(make([]byte, maxDecodedBodyBytes+1))

	cases := []struct {
		name   string
		lines  []string // the Content-Encoding header's lines; nil for none
		body   []byte
		header string // the Content-Encoding kept; "" for none
		// undecodable is set when the body cannot be read.
		undecodable bool
	}{
		{name: "no coding", body: []byte(text)},
		{name: "identity", lines: []string{"identity"}, body: []byte(text)},
		{name: "br", lines: []string{"br"}, body: brotli([]byte(text)), header: "br"},
		{name: "brotli, as the request decoder reads it", lines: []string{"brotli"}, body: brotli([]byte(text)), header: "brotli"},
		{name: "x-gzip", lines: []string{"x-gzip"}, body: gzipped([]byte(text)), header: "x-gzip"},
		{name: "deflate", lines: []string{"deflate"}, body: fasthttp.AppendDeflateBytes(nil, []byte(text)), header: "deflate"},
		{name: "zstd", lines: []string{"zstd"}, body: fasthttp.AppendZstdBytes(nil, []byte(text)), header: "zstd"},
		{name: "stacked, the last applied decoded first", lines: []string{"gzip, br"}, body: brotli(gzipped([]byte(text))), header: "gzip, br"},
		{name: "stacked on two lines, which are one list", lines: []string{"gzip", "br"}, body: brotli(gzipped([]byte(text))), header: "gzip, br"},
		{name: "names in any case, identity among them", lines: []string{"Identity, BR"}, body: brotli([]byte(text)), header: "Identity, BR"},
		{name: "an empty body in a coding", lines: []string{"br"}, body: []byte{}, header: "br"},
		{name: "a coding the router does not decode", lines: []string{"compress"}, body: []byte("\x1f\x9d\x90\x7b\x00"), header: "compress", undecodable: true},
		{name: "one coding of a stack the router does not decode", lines: []string{"gzip, x-custom"}, body: gzipped([]byte(text)), header: "gzip, x-custom", undecodable: true},
		{name: "a stack named in the wrong order", lines: []string{"br, gzip"}, body: brotli(gzipped([]byte(text))), header: "br, gzip", undecodable: true},
		{name: "a body cut short", lines: []string{"br"}, body: []byte("\x1b\x03\x00\xf8"), header: "br", undecodable: true},
		{name: "a body that decodes past the bound", lines: []string{"gzip, identity"}, body: bomb, header: "gzip, identity", undecodable: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{"Content-Type": {"application/json"}}
			if tc.lines != nil {
				header["Content-Encoding"] = tc.lines
			}
			got := NewHTTPStatusError(http.StatusServiceUnavailable, "503 Service Unavailable", header, tc.body)
			require.Equal(t, tc.header, got.ContentEncoding)
			require.Equal(t, tc.undecodable, got.BodyUndecodable)
			require.Equal(t, "application/json", got.ContentType)
			switch {
			case tc.undecodable:
				require.Nil(t, got.Body, "a body the router cannot decode is not read")
				require.Equal(t, tc.body, got.EncodedBody, "the bytes as the node sent them")
			case tc.header == "":
				require.Equal(t, tc.body, got.Body)
				require.Nil(t, got.EncodedBody, "a body in no coding is kept once")
			case len(tc.body) == 0:
				require.Empty(t, got.Body)
			default:
				require.Equal(t, text, string(got.Body), "the body is read decoded")
				require.Equal(t, tc.body, got.EncodedBody, "the bytes as the node sent them")
			}
		})
	}
}

// A 429 is a rate refusal by its status, whatever its body (rulebook Part I C4): one whose body the
// router cannot decode still holds the endpoint off for the wait it asked for, though its body is
// never forwarded.
func TestNewHTTPStatusError_AnUndecodable429IsStillARateRefusal(t *testing.T) {
	got := NewHTTPStatusError(http.StatusTooManyRequests, "429 Too Many Requests",
		http.Header{"Content-Encoding": {"compress"}, "Retry-After": {"7"}}, []byte("\x1f\x9d\x90\x7b\x00"))
	require.True(t, got.BodyUndecodable)
	require.True(t, errors.Is(got, common.StatusCodeError429))
	require.True(t, common.RefusedForRate(got))
	retryAfter, ok := common.RetryAfterFrom(got)
	require.True(t, ok)
	require.Equal(t, 7*time.Second, retryAfter)
}

// The log excerpt of a node's answer is its decoded text, its secrets withheld, and the line names
// the coding the body came in. A body the router cannot decode is logged empty, with its coding.
func TestUpstreamAnswerLogAttrs_LogTheDecodedBody(t *testing.T) {
	const key = "0123456789abcdef0123456789abcdef"
	text := `rejected by https://node.example/v2/` + key
	encoded := NewHTTPStatusError(http.StatusServiceUnavailable, "503 Service Unavailable",
		http.Header{"Content-Encoding": {"br"}}, fasthttp.AppendBrotliBytes(nil, []byte(text)))
	logged := func(err error) map[string]string {
		fields := map[string]string{}
		for _, attr := range UpstreamAnswerLogAttrs(err) {
			fields[attr.Key] = fmt.Sprint(attr.Value)
		}
		return fields
	}
	fields := logged(encoded)
	require.Equal(t, utils.RedactSecrets(text), fields["upstream_body"])
	require.NotContains(t, fields["upstream_body"], key)
	require.Equal(t, "br", fields["upstream_content_encoding"])

	undecodable := NewHTTPStatusError(http.StatusServiceUnavailable, "", http.Header{"Content-Encoding": {"compress"}}, []byte("\x1f\x9d\x90"))
	fields = logged(undecodable)
	require.Empty(t, fields["upstream_body"])
	require.Equal(t, "compress", fields["upstream_content_encoding"])

	plain := NewHTTPStatusError(http.StatusServiceUnavailable, "", http.Header{}, []byte(strings.Repeat("x", 10)))
	require.NotContains(t, logged(plain), "upstream_content_encoding", "a body in no coding names none")
}

// The bound on a decoded body is the largest reply the router reads into one buffer: a body that
// decodes to exactly that much is read.
func TestDecodeContentCodings_ABodyAtTheBoundIsRead(t *testing.T) {
	decoded, err := decodeContentCodings(fasthttp.AppendGzipBytes(nil, make([]byte, maxDecodedBodyBytes)), []string{"gzip"})
	require.NoError(t, err)
	require.Len(t, decoded, maxDecodedBodyBytes)
	require.True(t, bytes.Equal(decoded, make([]byte, maxDecodedBodyBytes)))
}
