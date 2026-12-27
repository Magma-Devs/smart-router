package routersession

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/gzip"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/valyala/fasthttp"
)

// errNoInflateLimit is gunzip's refusal of a limit of 0 or less: every inflate has a bound.
var errNoInflateLimit = errors.New("inflating gzip: no limit above zero")

// gzipReaders keeps inflaters for reuse. An upstream that gzips does it on every
// reply, the tiny ones too (tatum compresses a 44-byte getSlot answer), and building
// a reader allocates ~37 KB and takes several times longer than inflating a reply
// that size.
var gzipReaders sync.Pool

// maxInflatedReplyBytes bounds what the router inflates of a node's reply in a lone gzip under a
// status below 400: 512 MiB, common.GRPCMaxCallRecvMsgSize, the size the router takes of a gRPC
// message unless the url sets its own (GrpcConfig.MaxReceiveMessageSize), so every interface has one
// default. A reply under a status of 400 or more is inflated within maxDecodedBodyBytes instead
// (readFailedGzipReply).
const maxInflatedReplyBytes = common.GRPCMaxCallRecvMsgSize

// inflatedReplyBoundOverride, when not zero, replaces maxInflatedReplyBytes for every read
// (inflatedReplyBound). Only tests set it, through SwapInflatedReplyBoundForTest. A test changes it
// while relay goroutines an earlier test left running may still read it, so it is an atomic, as
// benchAfterOverride is.
var inflatedReplyBoundOverride atomic.Int64

// inflatedReplyBound is the bound in force for a reply under a status below 400 in a lone gzip:
// maxInflatedReplyBytes, or a test's override.
func inflatedReplyBound() int {
	if bound := inflatedReplyBoundOverride.Load(); bound != 0 {
		return int(bound)
	}
	return maxInflatedReplyBytes
}

// SwapInflatedReplyBoundForTest makes bound the size the router inflates a reply under a status below
// 400 in a lone gzip within, until the returned restore runs. For tests only, so a test past the bound
// does not inflate 512 MiB. Zero clears the override.
func SwapInflatedReplyBoundForTest(bound int) (restore func()) {
	previous := inflatedReplyBoundOverride.Swap(int64(bound))
	return func() { inflatedReplyBoundOverride.Store(previous) }
}

// readHTTPResponseBody reads resp's body, and inflates it when the upstream gzipped
// it. net/http will not: it decodes only the gzip it asked for itself, and never
// asks once the request carries an Accept-Encoding. A body left as it arrived goes
// through readResponseBody, which presizes it from its Content-Length (MAG-3845).
//
// Decoding follows the reply's Content-Encoding, not the request's Accept-Encoding.
// The header is what says what the bytes are, and an upstream that gzips despite
// identity would otherwise hand the relay path a body it cannot parse.
//
// Inflating drops Content-Encoding and Content-Length from resp.Header, as net/http
// does when it decodes. The headers travel with the reply to the client, and have to
// describe the bytes returned rather than the ones on the wire.
//
// A reply under a status below 400 is inflated within maxInflatedReplyBytes (512 MiB).
// One that does not inflate within it is not read, as a stream that does not inflate is
// not: the relay ranks it as no answer, and another provider is asked. A write's copy so
// answered may have run.
//
// A failed reply (a status of 400 or more) is inflated within maxDecodedBodyBytes, as
// a node's failed answer in any other coding is decoded (decodeContentCodings,
// MAG-6466). One that does not inflate within it is not read, as a stream that does
// not inflate is not, but for a 429: a 429 is the node's throttle whatever its body
// (rulebook Part I C4), so its bytes and its Content-Encoding stay as they came, and
// NewHTTPStatusError reads it as a body the router cannot decode.
func readHTTPResponseBody(resp *http.Response) ([]byte, error) {
	if !isGzipContentEncoding(resp.Header) {
		return readResponseBody(resp)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return readFailedGzipReply(resp)
	}
	body, err := gunzip(resp.Body, inflatedReplyBound())
	if err != nil {
		return nil, fmt.Errorf("inflating gzip reply: %w", err)
	}
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	return body, nil
}

// readFailedGzipReply is readHTTPResponseBody for a failed reply in a lone gzip coding. It reads the
// compressed bytes whole first: a 429 that does not inflate within the bound keeps them.
func readFailedGzipReply(resp *http.Response) ([]byte, error) {
	compressed, err := readResponseBody(resp)
	if err != nil {
		return nil, err
	}
	body, err := gunzip(bytes.NewReader(compressed), maxDecodedBodyBytes)
	if err != nil {
		if resp.StatusCode == http.StatusTooManyRequests {
			return compressed, nil
		}
		return nil, fmt.Errorf("inflating gzip reply: %w", err)
	}
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	return body, nil
}

// isGzipContentEncoding reports whether the reply's only content coding is gzip.
// x-gzip is the alias RFC 9110 says to treat as gzip. Stacked codings ("gzip, br",
// or two header lines) are left encoded, as every reply was before the router could
// inflate one.
func isGzipContentEncoding(header http.Header) bool {
	codings := header.Values("Content-Encoding")
	if len(codings) != 1 {
		return false
	}
	coding := strings.TrimSpace(codings[0])
	return strings.EqualFold(coding, "gzip") || strings.EqualFold(coding, "x-gzip")
}

// gunzip inflates a whole gzip stream, concatenated members included, as it is
// read: the compressed bytes are never held whole. Content-Length counts the
// compressed bytes, so unlike an identity reply the inflated body is not presized,
// and readUnsizedBody collects it. An empty stream is an empty body (a 204, or the
// reply to a HEAD). A truncated stream or a checksum mismatch is an error. limit
// bounds the inflated body: it stops one byte past limit and returns
// fasthttp.ErrBodyTooLarge without building the body, so a stream that inflates
// further costs no more than its read buffers. Every caller passes one
// (readHTTPResponseBody, readFailedGzipReply). A limit of 0 or less is refused
// (errNoInflateLimit): the stream is read through a reader of limit+1 bytes, which would
// cut it short without an error.
func gunzip(r io.Reader, limit int) ([]byte, error) {
	if limit <= 0 {
		return nil, errNoInflateLimit
	}
	zr, ok := gzipReaders.Get().(*gzip.Reader)
	if !ok {
		zr = new(gzip.Reader)
	}
	defer gzipReaders.Put(zr)
	if err := zr.Reset(r); err != nil {
		if err == io.EOF {
			return []byte{}, nil
		}
		return nil, err
	}
	body, err := readUnsizedBodyWithin(io.LimitReader(zr, int64(limit)+1), limit)
	if err != nil {
		return nil, err
	}
	return body, nil
}

// unsizedBodyChunkBytes is the size of one read buffer: four of HTTP/2's 16 KB DATA frames.
const unsizedBodyChunkBytes = 64 << 10

// unsizedBodyFreeChunks is how many read buffers wait for reuse between reads: 32 MiB. Buffers a
// burst of reads frees beyond it are left to the collector, so an idle router holds at most this.
const unsizedBodyFreeChunks = 512

type unsizedBodyChunk [unsizedBodyChunkBytes]byte

// unsizedBodyChunks holds the read buffers that wait for reuse. They are all one size, so a buffer
// a 7 MB block reply used serves a 44-byte getSlot answer next.
var unsizedBodyChunks = make(chan *unsizedBodyChunk, unsizedBodyFreeChunks)

// readUnsizedBody reads r to its end when nothing announced how long it is: an HTTP/2 reply with
// no Content-Length, or a body being inflated. It returns what io.ReadAll returns, the bytes read
// so far beside a read error included. The bytes are read into reused 64 KB buffers and copied
// once into a slice of the body's size, which bytes.Join allocates without clearing. io.ReadAll
// allocates and clears a chain of growing buffers instead: 15.6 MB for a 7 MB reply (MAG-5810).
//
// When no buffer is free, because reads in flight hold them all (as while large replies are read),
// the first 64 KB are read as io.ReadAll reads them, and only a longer body takes fresh buffers: a
// fresh, cleared 64 KB buffer would cost a 44-byte reply over a hundred times what io.ReadAll does.
func readUnsizedBody(r io.Reader) ([]byte, error) {
	return readUnsizedBodyWithin(r, 0)
}

// readUnsizedBodyWithin is readUnsizedBody that, when limit is above zero, stops as soon as it has
// read more than limit bytes: it returns fasthttp.ErrBodyTooLarge and no body, without copying the
// bytes read into one, and its read buffers go back for reuse.
func readUnsizedBodyWithin(r io.Reader, limit int) ([]byte, error) {
	var (
		chunks  []*unsizedBodyChunk
		filled  int // bytes in the last chunk
		read    int // bytes in every chunk
		readErr error
	)
	select {
	case chunk := <-unsizedBodyChunks:
		chunks = append(chunks, chunk)
	default:
		head, err := io.ReadAll(io.LimitReader(r, unsizedBodyChunkBytes))
		if limit > 0 && len(head) > limit {
			return nil, fasthttp.ErrBodyTooLarge
		}
		if err != nil || len(head) < unsizedBodyChunkBytes {
			return head[:len(head):len(head)], err
		}
		chunk := new(unsizedBodyChunk)
		filled = copy(chunk[:], head)
		read = filled
		chunks = append(chunks, chunk)
	}
	for {
		if filled == unsizedBodyChunkBytes {
			var chunk *unsizedBodyChunk
			select {
			case chunk = <-unsizedBodyChunks:
			default:
				chunk = new(unsizedBodyChunk)
			}
			chunks = append(chunks, chunk)
			filled = 0
		}
		n, err := r.Read(chunks[len(chunks)-1][filled:])
		filled += n
		read += n
		if limit > 0 && read > limit {
			releaseUnsizedBodyChunks(chunks)
			return nil, fasthttp.ErrBodyTooLarge
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			break
		}
	}
	var body []byte
	if len(chunks) == 1 {
		body = make([]byte, filled)
		copy(body, chunks[0][:filled])
	} else {
		parts := make([][]byte, len(chunks))
		for i, chunk := range chunks {
			parts[i] = chunk[:]
		}
		parts[len(parts)-1] = chunks[len(chunks)-1][:filled]
		body = bytes.Join(parts, nil)
	}
	releaseUnsizedBodyChunks(chunks)
	return body, readErr
}

// releaseUnsizedBodyChunks gives chunks back for reuse, as many as unsizedBodyChunks has room for.
func releaseUnsizedBodyChunks(chunks []*unsizedBodyChunk) {
	for _, chunk := range chunks {
		select {
		case unsizedBodyChunks <- chunk:
		default:
		}
	}
}
