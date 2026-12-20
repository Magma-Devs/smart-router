package routersession

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"math"
	"net/http"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// framedReader hands a body out in frames of a fixed size, as an HTTP/2 body does, and can fail
// after a number of bytes.
type framedReader struct {
	data      []byte
	frame     int
	failAfter int // fail once this many bytes are out; negative never fails
	failWith  error
	off       int
}

func (f *framedReader) Read(p []byte) (int, error) {
	if f.failAfter >= 0 && f.off >= f.failAfter {
		return 0, f.failWith
	}
	if f.off >= len(f.data) {
		return 0, io.EOF
	}
	end := min(f.off+f.frame, len(f.data), f.off+len(p))
	if f.failAfter >= 0 {
		end = min(end, f.failAfter)
	}
	n := copy(p, f.data[f.off:end])
	f.off += n
	return n, nil
}

func patterned(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*31 + i>>8)
	}
	return data
}

// readUnsizedBody returns what io.ReadAll returns, for sizes on every side of a chunk boundary
// and frames that do and do not divide a chunk.
func TestReadUnsizedBody_ReturnsWhatReadAllReturns(t *testing.T) {
	sizes := []int{
		0, 1, 511, 512, unsizedBodyChunkBytes - 1, unsizedBodyChunkBytes, unsizedBodyChunkBytes + 1,
		3*unsizedBodyChunkBytes + 7, 7 << 20,
	}
	for _, size := range sizes {
		for _, frame := range []int{1 << 14, 1000, unsizedBodyChunkBytes, 1 << 20} {
			data := patterned(size)
			want, wantErr := io.ReadAll(&framedReader{data: data, frame: frame, failAfter: -1})
			got, gotErr := readUnsizedBody(&framedReader{data: data, frame: frame, failAfter: -1})
			require.NoError(t, wantErr)
			require.NoError(t, gotErr)
			require.NotNil(t, got, "size %d: an empty body is an empty slice, not nil", size)
			require.True(t, bytes.Equal(want, got), "size %d frame %d", size, frame)
			require.Equal(t, len(got), cap(got), "size %d: the slice is as long as the body", size)
		}
	}
}

// A read error comes back beside the bytes read before it, as io.ReadAll returns it.
func TestReadUnsizedBody_ReturnsTheBytesReadBeforeAnError(t *testing.T) {
	cut := errors.New("stream error: stream ID 7; INTERNAL_ERROR")
	data := patterned(3*unsizedBodyChunkBytes + 100)
	for _, failAfter := range []int{0, 1, unsizedBodyChunkBytes, 2*unsizedBodyChunkBytes + 5} {
		want, wantErr := io.ReadAll(&framedReader{data: data, frame: 1 << 14, failAfter: failAfter, failWith: cut})
		got, gotErr := readUnsizedBody(&framedReader{data: data, frame: 1 << 14, failAfter: failAfter, failWith: cut})
		require.ErrorIs(t, wantErr, cut)
		require.ErrorIs(t, gotErr, cut)
		require.True(t, bytes.Equal(want, got), "failAfter %d: %d bytes, want %d", failAfter, len(got), len(want))
		require.Len(t, got, failAfter)
	}
}

// A returned body is its own memory: a later read that reuses the chunks leaves it as it was.
func TestReadUnsizedBody_ABodyIsNotTouchedByALaterRead(t *testing.T) {
	first := patterned(2*unsizedBodyChunkBytes + 9)
	got, err := readUnsizedBody(&framedReader{data: first, frame: 1 << 14, failAfter: -1})
	require.NoError(t, err)
	for i := 0; i < 8; i++ {
		other, err := readUnsizedBody(&framedReader{data: bytes.Repeat([]byte{0xEE}, 3*unsizedBodyChunkBytes), frame: 1 << 14, failAfter: -1})
		require.NoError(t, err)
		require.Len(t, other, 3*unsizedBodyChunkBytes)
	}
	require.True(t, bytes.Equal(first, got))
}

// allocatedPerRead is the heap a read of body allocates, averaged over a few reads after one that
// fills the free list. TotalAlloc counts the whole process, so a goroutine an earlier test left
// running can only add to a round: the least of a few rounds is the read's own.
func allocatedPerRead(t *testing.T, read func() []byte) uint64 {
	t.Helper()
	read()
	const rounds, runs = 3, 8
	least := uint64(math.MaxUint64)
	for round := 0; round < rounds; round++ {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := 0; i < runs; i++ {
			read()
		}
		runtime.ReadMemStats(&after)
		least = min(least, (after.TotalAlloc-before.TotalAlloc)/runs)
	}
	return least
}

// A 7 MB reply with no announced length costs its own size in allocations, not the 15.6 MB
// io.ReadAll's growing buffers cost. Reverting readResponseBody or gunzip to io.ReadAll fails this.
func TestUnsizedBodies_AllocateTheBodyOnce(t *testing.T) {
	body := patterned(7 << 20)
	limit := uint64(len(body)) * 11 / 10

	identity := allocatedPerRead(t, func() []byte {
		resp := &http.Response{Header: http.Header{}, ContentLength: -1, Body: io.NopCloser(&framedReader{data: body, frame: 1 << 14, failAfter: -1})}
		got, err := readHTTPResponseBody(resp)
		require.NoError(t, err)
		return got
	})
	require.Less(t, identity, limit, "an identity body of unknown length")

	readAll := allocatedPerRead(t, func() []byte {
		got, err := io.ReadAll(&framedReader{data: body, frame: 1 << 14, failAfter: -1})
		require.NoError(t, err)
		return got
	})
	require.Greater(t, readAll, limit, "io.ReadAll stopped allocating its growth: this test no longer tells the two apart")

	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	_, err := zw.Write(body)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	// The inflater's own buffers are pooled with it; what is left over the body is small.
	inflated := allocatedPerRead(t, func() []byte {
		resp := &http.Response{
			Header: http.Header{"Content-Encoding": {"gzip"}}, ContentLength: int64(compressed.Len()),
			Body: io.NopCloser(bytes.NewReader(compressed.Bytes())),
		}
		got, err := readHTTPResponseBody(resp)
		require.NoError(t, err)
		require.Len(t, got, len(body))
		return got
	})
	require.Less(t, inflated, limit, "an inflated body")
}

// A body with an announced length is still read into one buffer of that size, and one announced
// above the presize bound still goes through io.ReadAll.
func TestReadResponseBody_AnAnnouncedLengthIsReadIntoOneBuffer(t *testing.T) {
	body := patterned(3 << 20)
	announced := allocatedPerRead(t, func() []byte {
		resp := &http.Response{Header: http.Header{}, ContentLength: int64(len(body)), Body: io.NopCloser(&framedReader{data: body, frame: 1 << 14, failAfter: -1})}
		got, err := readResponseBody(resp)
		require.NoError(t, err)
		require.True(t, bytes.Equal(body, got))
		return got
	})
	require.Less(t, announced, uint64(len(body))*11/10)
}

// A read longer than the free list leaves the list full and gives the rest of its buffers to the
// collector, so the buffers an idle router keeps are bounded by unsizedBodyFreeChunks.
func TestReadUnsizedBody_KeepsAtMostTheFreeListOfBuffers(t *testing.T) {
	for len(unsizedBodyChunks) > 0 {
		<-unsizedBodyChunks
	}
	body := patterned((unsizedBodyFreeChunks + 40) * unsizedBodyChunkBytes)
	got, err := readUnsizedBody(&framedReader{data: body, frame: 1 << 14, failAfter: -1})
	require.NoError(t, err)
	require.True(t, bytes.Equal(body, got))
	require.Equal(t, unsizedBodyFreeChunks, len(unsizedBodyChunks))

	small, err := readUnsizedBody(&framedReader{data: patterned(3 * unsizedBodyChunkBytes), frame: 1 << 14, failAfter: -1})
	require.NoError(t, err)
	require.Len(t, small, 3*unsizedBodyChunkBytes)
	require.Equal(t, unsizedBodyFreeChunks, len(unsizedBodyChunks), "a read returns the buffers it took")
}

// While reads in flight hold every free buffer, as large replies do, a short reply allocates what
// io.ReadAll allocates for it, not a fresh 64 KB buffer; a longer one still reads all its bytes.
func TestReadUnsizedBody_AShortBodyTakesNoFreshBufferWhenNoneIsFree(t *testing.T) {
	held := make([]*unsizedBodyChunk, 0, unsizedBodyFreeChunks+16)
	holdAll := func() {
		for len(unsizedBodyChunks) > 0 {
			held = append(held, <-unsizedBodyChunks)
		}
	}
	t.Cleanup(func() {
		for _, chunk := range held {
			select {
			case unsizedBodyChunks <- chunk:
			default:
			}
		}
	})

	short := patterned(44)
	allocated := allocatedPerRead(t, func() []byte {
		holdAll()
		got, err := readUnsizedBody(&framedReader{data: short, frame: 1 << 14, failAfter: -1})
		require.NoError(t, err)
		require.True(t, bytes.Equal(short, got))
		require.Equal(t, len(got), cap(got), "the slice is as long as the body")
		return got
	})
	require.Less(t, allocated, uint64(unsizedBodyChunkBytes), "a 44-byte reply allocates less than one read buffer")
	require.Zero(t, len(unsizedBodyChunks), "a short read puts no buffer on the free list")

	for _, size := range []int{0, unsizedBodyChunkBytes - 1, unsizedBodyChunkBytes, unsizedBodyChunkBytes + 1, 3*unsizedBodyChunkBytes + 7} {
		holdAll()
		data := patterned(size)
		got, err := readUnsizedBody(&framedReader{data: data, frame: 1000, failAfter: -1})
		require.NoError(t, err)
		require.NotNil(t, got, "size %d: an empty body is an empty slice, not nil", size)
		require.True(t, bytes.Equal(data, got), "size %d", size)
		require.Equal(t, len(got), cap(got), "size %d: the slice is as long as the body", size)
	}

	for _, failAfter := range []int{0, 100, unsizedBodyChunkBytes, unsizedBodyChunkBytes + 100} {
		holdAll()
		cut := errors.New("stream reset")
		data := patterned(2 * unsizedBodyChunkBytes)
		want, wantErr := io.ReadAll(&framedReader{data: data, frame: 1000, failAfter: failAfter, failWith: cut})
		got, gotErr := readUnsizedBody(&framedReader{data: data, frame: 1000, failAfter: failAfter, failWith: cut})
		require.ErrorIs(t, wantErr, cut)
		require.ErrorIs(t, gotErr, cut, "cut after %d", failAfter)
		require.True(t, bytes.Equal(want, got), "cut after %d", failAfter)
	}
}

func BenchmarkUnsizedBody(b *testing.B) {
	body := patterned(7 << 20)
	b.Run("readUnsizedBody", func(b *testing.B) {
		b.SetBytes(int64(len(body)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := readUnsizedBody(&framedReader{data: body, frame: 1 << 14, failAfter: -1}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("io.ReadAll", func(b *testing.B) {
		b.SetBytes(int64(len(body)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := io.ReadAll(&framedReader{data: body, frame: 1 << 14, failAfter: -1}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// readUnsizedBodyWithin reads a body of at most limit bytes as readUnsizedBody does, and one past it
// as no body: fasthttp.ErrBodyTooLarge, with the buffers it took given back. That holds whether the
// read starts on a free buffer or, when none is free, on what io.ReadAll reads (MAG-6493).
func TestReadUnsizedBodyWithin_StopsPastTheLimit(t *testing.T) {
	held := make([]*unsizedBodyChunk, 0, unsizedBodyFreeChunks+16)
	holdAll := func() {
		for len(unsizedBodyChunks) > 0 {
			held = append(held, <-unsizedBodyChunks)
		}
	}
	giveBack := func() {
		for _, chunk := range held {
			select {
			case unsizedBodyChunks <- chunk:
			default:
			}
		}
		held = held[:0]
	}
	t.Cleanup(giveBack)

	for _, noneFree := range []bool{false, true} {
		for _, limit := range []int{100, unsizedBodyChunkBytes - 1, unsizedBodyChunkBytes, 3*unsizedBodyChunkBytes + 7} {
			for _, size := range []int{0, limit - 1, limit, limit + 1, 4 * limit} {
				if noneFree {
					holdAll()
				} else {
					giveBack()
					select {
					case unsizedBodyChunks <- new(unsizedBodyChunk):
					default:
					}
				}
				data := patterned(size)
				got, err := readUnsizedBodyWithin(&framedReader{data: data, frame: 1000, failAfter: -1}, limit)
				if size > limit {
					require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge, "noneFree=%t limit=%d size=%d", noneFree, limit, size)
					require.Nil(t, got)
					continue
				}
				require.NoError(t, err, "noneFree=%t limit=%d size=%d", noneFree, limit, size)
				require.True(t, bytes.Equal(data, got), "noneFree=%t limit=%d size=%d", noneFree, limit, size)
			}
		}
	}

	giveBack()
	for len(unsizedBodyChunks) > 0 {
		<-unsizedBodyChunks
	}
	_, err := readUnsizedBodyWithin(&framedReader{data: patterned(10 * unsizedBodyChunkBytes), frame: 1 << 14, failAfter: -1}, 5*unsizedBodyChunkBytes)
	require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
	require.Equal(t, 6, len(unsizedBodyChunks), "the buffers a read past the limit took go back for reuse")

	data := patterned(10 * unsizedBodyChunkBytes)
	got, err := readUnsizedBodyWithin(&framedReader{data: data, frame: 1 << 14, failAfter: -1}, 0)
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, got), "a limit of 0 reads to the end, as readUnsizedBody does")
}
