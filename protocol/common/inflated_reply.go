package common

import (
	"fmt"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/valyala/fasthttp"
)

// MaxInflatedReplyBytes bounds what the router inflates of a node's reply in a lone gzip under a
// status below 400: 128 MiB, about twice the largest reply seen in production (61.4 MB, on Stellar's
// REST). A reply under a status of 400 or more is inflated within MaxDecodedErrorBodyBytes instead.
// A relay's reply (routersession's readHTTPResponseBody) and the reply to one of the router's own
// checks (BoundInflatedReply) have the same two bounds.
const MaxInflatedReplyBytes = 128 << 20

// MaxDecodedErrorBodyBytes bounds what the router decodes of a node's error body from its
// Content-Encoding. 1 MiB is far above the failed answers seen in production, a few KiB at most, and
// it holds a large batch's array of errors (a thousand elements of about 120 bytes); it is below
// the 4 MiB a listener decodes of a request's body (fiber.DefaultBodyLimit, chainlib's
// decodeRequestBody).
const MaxDecodedErrorBodyBytes = 1 << 20

// inflatedReplyBoundOverride, when not zero, replaces MaxInflatedReplyBytes for every read
// (InflatedReplyBound). Only tests set it, through SwapInflatedReplyBoundForTest. A test changes it
// while relay goroutines an earlier test left running may still read it, so it is an atomic, as
// benchAfterOverride is.
var inflatedReplyBoundOverride atomic.Int64

// InflatedReplyBound is the bound in force for a reply under a status below 400 in a lone gzip:
// MaxInflatedReplyBytes, or a test's override.
func InflatedReplyBound() int {
	if bound := inflatedReplyBoundOverride.Load(); bound != 0 {
		return int(bound)
	}
	return MaxInflatedReplyBytes
}

// SwapInflatedReplyBoundForTest makes bound the size the router inflates a reply under a status below
// 400 in a lone gzip within, until the returned restore runs. For tests only, so a test past the bound
// does not inflate 128 MiB. Zero clears the override.
func SwapInflatedReplyBoundForTest(bound int) (restore func()) {
	previous := inflatedReplyBoundOverride.Swap(int64(bound))
	return func() { inflatedReplyBoundOverride.Store(previous) }
}

// BoundInflatedReply bounds what resp's body reads to when the transport inflates it: within
// InflatedReplyBound, or within MaxDecodedErrorBodyBytes under a status of 400 or more, as a relay's
// reply is. Past the bound a read fails with fasthttp.ErrBodyTooLarge.
//
// The clients that send the router's own checks (chainlib's doHTTP, rpcclient's doRequest) set no
// Accept-Encoding, so net/http asks for gzip and inflates the reply as it is read, which
// resp.Uncompressed says. A relay sets one and inflates its reply itself. A body that came
// uncompressed is left as it is.
func BoundInflatedReply(resp *http.Response) {
	if !resp.Uncompressed {
		return
	}
	limit := InflatedReplyBound()
	if resp.StatusCode >= http.StatusBadRequest {
		limit = MaxDecodedErrorBodyBytes
	}
	resp.Body = &boundedInflatedBody{ReadCloser: resp.Body, left: limit}
}

// boundedInflatedBody is an inflated body that reads to its end within left bytes, or fails.
type boundedInflatedBody struct {
	io.ReadCloser
	left int // what may still be read; below zero once the body ran past its bound
}

func (b *boundedInflatedBody) Read(p []byte) (int, error) {
	if b.left < 0 {
		return 0, errInflatedReplyTooLarge
	}
	// One byte past what is left tells a body that ends at the bound from one that runs past it.
	if len(p) > b.left+1 {
		p = p[:b.left+1]
	}
	n, err := b.ReadCloser.Read(p)
	if n > b.left {
		n, b.left = b.left, -1
		return n, errInflatedReplyTooLarge
	}
	b.left -= n
	return n, err
}

// errInflatedReplyTooLarge reads as the relay's refusal of the same reply does.
var errInflatedReplyTooLarge = fmt.Errorf("inflating gzip reply: %w", fasthttp.ErrBodyTooLarge)
