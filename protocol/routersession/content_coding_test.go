package routersession

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// MAG-6466: a node's error body sent in a content coding is read decoded, so every reading of it
// (its classification, its records, its masking, its log excerpt) reads the node's text. Its
// Content-Encoding is kept for the log. A coding the router does not decode, a body that does not
// decode as its coding says, and one that decodes past the bound are bodies the router cannot read;
// but a coding the router does not know on a body that is JSON as it came is read as no coding.
func TestNewHTTPStatusError_DecodesTheBodyFromItsContentEncoding(t *testing.T) {
	const text = `{"error":"node is syncing"}`
	brotli := func(body []byte) []byte { return fasthttp.AppendBrotliBytes(nil, body) }
	gzipped := func(body []byte) []byte { return fasthttp.AppendGzipBytes(nil, body) }
	pastTheBound := gzipped(make([]byte, maxDecodedBodyBytes+1))

	cases := []struct {
		name   string
		lines  []string // the Content-Encoding header's lines; nil for none
		body   []byte
		header string // the Content-Encoding kept; "" for none
		// undecodable is set when the body cannot be read.
		undecodable bool
		// asItCame is set when the body is read as it came, whatever coding the header names.
		asItCame bool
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
		{name: "a coding the router does not know, on JSON as it came", lines: []string{"x-custom"}, body: []byte(text), header: "x-custom", asItCame: true},
		{name: "a coding the router does not know, on a body that is not JSON", lines: []string{"x-custom"}, body: []byte("node is syncing"), header: "x-custom", undecodable: true},
		{name: "a coding the router decodes, on JSON it does not decode", lines: []string{"br"}, body: []byte(text), header: "br", undecodable: true},
		{name: "one coding of a stack the router does not decode", lines: []string{"gzip, x-custom"}, body: gzipped([]byte(text)), header: "gzip, x-custom", undecodable: true},
		{name: "a stack named in the wrong order", lines: []string{"br, gzip"}, body: brotli(gzipped([]byte(text))), header: "br, gzip", undecodable: true},
		{name: "a body cut short", lines: []string{"br"}, body: []byte("\x1b\x03\x00\xf8"), header: "br", undecodable: true},
		{name: "a body that decodes past the bound", lines: []string{"gzip, identity"}, body: pastTheBound, header: "gzip, identity", undecodable: true},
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
			case tc.header == "":
				require.Equal(t, tc.body, got.Body)
			case tc.asItCame:
				require.Equal(t, tc.body, got.Body, "read as it came")
			case len(tc.body) == 0:
				require.Empty(t, got.Body)
			default:
				require.Equal(t, text, string(got.Body), "the body is read decoded")
			}
			require.Equal(t, !tc.undecodable, got.Forwardable(), "a 503 is forwarded only when its body can be read")
		})
	}
}

// A 429 is a rate refusal by its status, whatever its body (rulebook Part I C4): one whose body the
// router cannot decode still holds the endpoint off for the wait it asked for, and it is forwarded as
// the node's 429 with its Retry-After as it came, its body dropped.
func TestNewHTTPStatusError_AnUndecodable429IsStillARateRefusal(t *testing.T) {
	got := NewHTTPStatusError(http.StatusTooManyRequests, "429 Too Many Requests",
		http.Header{"Content-Encoding": {"compress"}, "Retry-After": {"7"}}, []byte("\x1f\x9d\x90\x7b\x00"))
	require.True(t, got.BodyUndecodable)
	require.True(t, got.Forwardable())
	require.Equal(t, "7", got.RetryAfterHeader)
	require.True(t, errors.Is(got, common.StatusCodeError429))
	require.True(t, common.RefusedForRate(got))
	retryAfter, ok := common.RetryAfterFrom(got)
	require.True(t, ok)
	require.Equal(t, 7*time.Second, retryAfter)
}

// ReadableBody is the body the results manager classifies a node's answer by. Under any status but a
// 2xx it is decoded as NewHTTPStatusError decodes it. Under a 2xx, and when the router cannot decode
// it, it is the body as it came (ReadDecodedUnder).
func TestReadableBody_IsTheBodyNewHTTPStatusErrorReads(t *testing.T) {
	const text = `{"error":"node is syncing"}`
	brotli := fasthttp.AppendBrotliBytes(nil, []byte(text))
	coded := http.Header{"Content-Encoding": {"br"}}
	for _, tc := range []struct {
		name        string
		status      int
		header      http.Header
		body        []byte
		want        []byte
		wantDecoded bool
	}{
		{"a 503 in a coding", http.StatusServiceUnavailable, coded, brotli, []byte(text), true},
		{"a 500 in a coding", http.StatusInternalServerError, coded, brotli, []byte(text), true},
		{"a 429 in a coding", http.StatusTooManyRequests, coded, brotli, []byte(text), true},
		{"a 400 in a coding", http.StatusBadRequest, coded, brotli, []byte(text), true},
		{"a 404 in a coding", http.StatusNotFound, coded, brotli, []byte(text), true},
		{"a 501 in a coding", http.StatusNotImplemented, coded, brotli, []byte(text), true},
		{"a 302 in a coding", http.StatusFound, coded, brotli, []byte(text), true},
		{"a 200 in a coding, read as it came", http.StatusOK, coded, brotli, brotli, false},
		{"a 204 in a coding, read as it came", http.StatusNoContent, coded, brotli, brotli, false},
		{"no HTTP status, read as it came", 0, coded, brotli, brotli, false},
		{"a 503 in no coding", http.StatusServiceUnavailable, http.Header{}, []byte(text), []byte(text), false},
		{"a 503 in a coding the router does not know, JSON as it came", http.StatusServiceUnavailable, http.Header{"Content-Encoding": {"x-custom"}}, []byte(text), []byte(text), false},
		{"a 503 the router cannot decode", http.StatusServiceUnavailable, http.Header{"Content-Encoding": {"compress"}}, []byte("\x1f\x9d"), []byte("\x1f\x9d"), false},
	} {
		got, decoded := ReadableBody(tc.status, tc.header, tc.body)
		require.Equal(t, string(tc.want), string(got), tc.name)
		require.Equal(t, tc.wantDecoded, decoded, tc.name)
		if tc.wantDecoded {
			require.Equal(t, string(NewHTTPStatusError(tc.status, "", tc.header, tc.body).Body), string(got), "%s: the body NewHTTPStatusError reads", tc.name)
		}
	}
}

// The log excerpt of a node's answer is its decoded text, masked, and the line names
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

// The Content-Encoding a node named is logged cut as its body is: a header can name any number of
// codings, and 16,000 stacked ones, a line each, join to 95,998 bytes. The cut keeps the start of the
// header, and leaves out a character it splits.
func TestUpstreamAnswerLogAttrs_CutTheContentEncodingAsTheBody(t *testing.T) {
	logged := func(err error) map[string]string {
		fields := map[string]string{}
		for _, attr := range UpstreamAnswerLogAttrs(err) {
			fields[attr.Key] = fmt.Sprint(attr.Value)
		}
		return fields
	}
	lines := make([]string, 16000)
	for i := range lines {
		lines[i] = "gzip"
	}
	stacked := NewHTTPStatusError(http.StatusServiceUnavailable, "503 Service Unavailable",
		http.Header{"Content-Encoding": lines}, []byte(strings.Repeat("x", 1000)))
	require.Len(t, stacked.ContentEncoding, 95998, "setup: the codings joined as one list")
	fields := logged(stacked)
	require.Len(t, fields["upstream_content_encoding"], upstreamBodyLogCap)
	require.True(t, strings.HasPrefix(stacked.ContentEncoding, fields["upstream_content_encoding"]), "the start of the node's header")
	require.LessOrEqual(t, len(fields["upstream_body"]), upstreamBodyLogCap)

	// A two-byte character across the cut is left out whole.
	split := NewHTTPStatusError(http.StatusServiceUnavailable, "", http.Header{"Content-Encoding": {strings.Repeat("a", upstreamBodyLogCap-1) + "é"}}, nil)
	require.Equal(t, strings.Repeat("a", upstreamBodyLogCap-1), logged(split)["upstream_content_encoding"])
}

// The bound on a decoded body is a body the router reads: one that decodes to exactly that much is
// read, and one byte more is a body the router cannot decode.
func TestDecodeContentCodings_ABodyAtTheBoundIsRead(t *testing.T) {
	decoded, err := decodeContentCodings(fasthttp.AppendGzipBytes(nil, make([]byte, maxDecodedBodyBytes)), []string{"gzip"})
	require.NoError(t, err)
	require.Len(t, decoded, maxDecodedBodyBytes)
	require.True(t, bytes.Equal(decoded, make([]byte, maxDecodedBodyBytes)))
}

// The bound sits below what a listener decodes of a request's body (fiber.DefaultBodyLimit, the
// bound chainlib's decodeRequestBody falls back to): one failed answer holds no more decoded text
// than the router already holds of one request.
func TestMaxDecodedBodyBytes_IsBelowWhatAListenerDecodesOfARequest(t *testing.T) {
	require.Less(t, maxDecodedBodyBytes, fiber.DefaultBodyLimit)
}

// A body that decodes past the bound is stopped one byte past it, in every coding the router
// decodes: the decode never holds the whole body. Each body here decodes to 64 times the bound, so a
// decode that did not stop would allocate at least that much for its output alone.
func TestDecodeContentCodings_StopsPastTheBound(t *testing.T) {
	plain := make([]byte, 64*maxDecodedBodyBytes)
	for _, coding := range []struct {
		name string
		body []byte
	}{
		{"gzip", fasthttp.AppendGzipBytes(nil, plain)},
		{"deflate", fasthttp.AppendDeflateBytes(nil, plain)},
		{"br", fasthttp.AppendBrotliBytes(nil, plain)},
		{"zstd", fasthttp.AppendZstdBytes(nil, plain)},
	} {
		// The first decode fills the decoder pools, as a router that has decoded one answer has.
		_, err := decodeContentCodings(coding.body, []string{coding.name})
		require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge, coding.name)
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err = decodeContentCodings(coding.body, []string{coding.name})
		runtime.ReadMemStats(&after)
		require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge, coding.name)
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(len(plain)), "%s: the decode stops at the bound", coding.name)
	}
}

// The bound covers the whole decode, across its codings: each coding's output counts against it, and
// the next coding gets only what is left. A genuine reply in two codings is read; so is one whose two
// decodes together stay within the bound. One whose two decodes together pass it is not, though each
// alone decodes to less than the bound, and neither is a coding the codings before it left nothing
// for.
func TestDecodeContentCodings_TheBoundCoversTheWholeDecode(t *testing.T) {
	stored := func(body []byte) []byte {
		return fasthttp.AppendGzipBytesLevel(nil, body, fasthttp.CompressNoCompression)
	}
	brotli := func(body []byte) []byte { return fasthttp.AppendBrotliBytes(nil, body) }
	gzipThenBr := []string{"gzip", "br"}

	text := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string has length 3, want 40 for common.Address"}}`)
	decoded, err := decodeContentCodings(brotli(fasthttp.AppendGzipBytes(nil, text)), gzipThenBr)
	require.NoError(t, err, "a genuine reply in gzip then br")
	require.Equal(t, text, decoded)

	for _, c := range []struct {
		name   string
		plain  int
		within bool
	}{
		{"two decodes that together stay within the bound", maxDecodedBodyBytes/2 - 1024, true},
		{"two decodes that together pass the bound", maxDecodedBodyBytes/2 + 1024, false},
	} {
		plain := make([]byte, c.plain)
		inner := stored(plain)
		require.Less(t, len(inner), maxDecodedBodyBytes, "%s: each coding alone decodes to less than the bound", c.name)
		require.Equal(t, c.within, len(inner)+len(plain) <= maxDecodedBodyBytes, "%s: setup", c.name)
		decoded, err := decodeContentCodings(brotli(inner), gzipThenBr)
		if c.within {
			require.NoError(t, err, c.name)
			require.Len(t, decoded, len(plain), c.name)
			continue
		}
		require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge, c.name)
	}

	// A gzip stream exactly the bound long, in br: decoding the br leaves nothing for the gzip, which
	// is not decoded at all, as the decoders would read a limit of nothing left as no limit.
	size := maxDecodedBodyBytes
	exactly := stored(make([]byte, size))
	for tries := 0; len(exactly) != maxDecodedBodyBytes; tries++ {
		require.Less(t, tries, 8, "setup: a stored gzip stream the bound long")
		size -= len(exactly) - maxDecodedBodyBytes
		exactly = stored(make([]byte, size))
	}
	_, err = decodeContentCodings(brotli(exactly), gzipThenBr)
	require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge, "a coding with nothing left of the bound")
}

// Thousands of codings, each decoding to less than the bound but together far past it, stop once
// their output passes the bound: decoding every one would produce, and allocate, at least the sum of
// their outputs, and the decode allocates a small part of that.
func TestDecodeContentCodings_ManyCodingsStopAtTheBound(t *testing.T) {
	const codingCount = 4000
	body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`)
	codings := make([]string, codingCount)
	var produced uint64 // what decoding every coding would produce
	for i := range codings {
		codings[i] = "gzip"
		produced += uint64(len(body))
		body = fasthttp.AppendGzipBytesLevel(nil, body, fasthttp.CompressNoCompression)
	}
	require.Less(t, len(body), maxDecodedBodyBytes, "setup: each coding alone decodes to less than the bound")

	// The first decode fills the decoder pools, as a router that has decoded one answer has.
	_, err := decodeContentCodings(body, codings)
	require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = decodeContentCodings(body, codings)
	runtime.ReadMemStats(&after)
	require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
	allocated := after.TotalAlloc - before.TotalAlloc
	require.Less(t, allocated, produced, "the decode stops at the bound: %d bytes allocated, %d produced by every coding", allocated, produced)
}

// MAG-6492: DecodeAnswer decodes a node's answer under any status but a 2xx before anything reads it,
// and the answer then names no coding: its body is the node's text, and Content-Encoding and
// Content-Length are gone, so a reply that forwards it sends it decoded. A coding the router does not
// know on JSON as it came is read as none. An answer the router cannot read is left as it came, with
// an error, for the sender to decide. A 2xx is left as it came.
func TestDecodeAnswer_DecodesAFailedAnswerInPlace(t *testing.T) {
	const text = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"nonce too low"}}`
	brotli := func(body []byte) []byte { return fasthttp.AppendBrotliBytes(nil, body) }
	gzipped := func(body []byte) []byte { return fasthttp.AppendGzipBytes(nil, body) }
	pastTheBound := brotli(bytes.Repeat([]byte("a"), maxDecodedBodyBytes+1))
	for _, tc := range []struct {
		name   string
		status int
		lines  []string // the Content-Encoding header's lines
		body   []byte
		// codings is the Content-Encoding DecodeAnswer reports; "" for none.
		codings string
		// decoded is set when the answer is the node's text afterwards, with no Content-Encoding.
		decoded bool
		// undecodable is set when the answer cannot be read and is left as it came.
		undecodable bool
	}{
		{name: "a 400 in br", status: http.StatusBadRequest, lines: []string{"br"}, body: brotli([]byte(text)), codings: "br", decoded: true},
		{name: "a 404 in deflate", status: http.StatusNotFound, lines: []string{"deflate"}, body: fasthttp.AppendDeflateBytes(nil, []byte(text)), codings: "deflate", decoded: true},
		{name: "a 501 in zstd", status: http.StatusNotImplemented, lines: []string{"zstd"}, body: fasthttp.AppendZstdBytes(nil, []byte(text)), codings: "zstd", decoded: true},
		{name: "a 400 in gzip then br, on two lines", status: http.StatusBadRequest, lines: []string{"gzip", "br"}, body: brotli(gzipped([]byte(text))), codings: "gzip, br", decoded: true},
		{name: "a 302 in br", status: http.StatusFound, lines: []string{"br"}, body: brotli([]byte(text)), codings: "br", decoded: true},
		{name: "a 500 in br", status: http.StatusInternalServerError, lines: []string{"br"}, body: brotli([]byte(text)), codings: "br", decoded: true},
		{name: "a 429 in br", status: http.StatusTooManyRequests, lines: []string{"br"}, body: brotli([]byte(text)), codings: "br", decoded: true},
		{name: "a 400 in a coding the router does not know, on JSON as it came", status: http.StatusBadRequest, lines: []string{"x-custom"}, body: []byte(text), codings: "x-custom", decoded: true},
		{name: "a 400 in no coding", status: http.StatusBadRequest, body: []byte(text)},
		{name: "a 200 in br, left as it came", status: http.StatusOK, lines: []string{"br"}, body: brotli([]byte(text))},
		{name: "a 400 in a coding the router does not decode", status: http.StatusBadRequest, lines: []string{"compress"}, body: []byte("\x1f\x9d\x90\x7b\x00"), codings: "compress", undecodable: true},
		{name: "a 400 in br cut short", status: http.StatusBadRequest, lines: []string{"br"}, body: []byte("\x1b\x03\x00\xf8"), codings: "br", undecodable: true},
		{name: "a 501 in br past the bound", status: http.StatusNotImplemented, lines: []string{"br"}, body: pastTheBound, codings: "br", undecodable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{"Content-Type": {"application/json"}, "Content-Length": {fmt.Sprint(len(tc.body))}}
			if tc.lines != nil {
				header["Content-Encoding"] = tc.lines
			}
			sent := append([]byte(nil), tc.body...)
			answer := &HTTPDirectRPCResponse{StatusCode: tc.status, Headers: header, Body: sent}
			codings, err := answer.DecodeAnswer()
			require.Equal(t, tc.codings, codings)
			require.Equal(t, "application/json", http.Header(answer.Headers).Get("Content-Type"), "other headers stay")
			switch {
			case tc.undecodable:
				require.Error(t, err)
				require.Equal(t, tc.body, answer.Body, "left as it came")
				require.Equal(t, tc.lines, http.Header(answer.Headers).Values("Content-Encoding"), "left as it came")
				require.NotEmpty(t, http.Header(answer.Headers).Get("Content-Length"))
			case tc.decoded:
				require.NoError(t, err)
				require.Equal(t, text, string(answer.Body))
				require.Empty(t, http.Header(answer.Headers).Values("Content-Encoding"), "the answer names no coding")
				require.Empty(t, http.Header(answer.Headers).Get("Content-Length"), "the length was the coded body's")
			default:
				require.NoError(t, err)
				require.Equal(t, tc.body, answer.Body, "left as it came")
				require.Equal(t, tc.lines, http.Header(answer.Headers).Values("Content-Encoding"))
			}
		})
	}
	t.Run("past the bound is the bound's error", func(t *testing.T) {
		answer := &HTTPDirectRPCResponse{StatusCode: http.StatusBadRequest, Headers: http.Header{"Content-Encoding": {"br"}}, Body: pastTheBound}
		_, err := answer.DecodeAnswer()
		require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
	})
	t.Run("no answer", func(t *testing.T) {
		var answer *HTTPDirectRPCResponse
		codings, err := answer.DecodeAnswer()
		require.Empty(t, codings)
		require.NoError(t, err)
	})
}
