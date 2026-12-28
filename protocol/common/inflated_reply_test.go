package common

import (
	"bytes"
	"io"
	"net/http"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func TestSwapInflatedReplyBoundForTest_RestoresTheBound(t *testing.T) {
	restoreOuter := SwapInflatedReplyBoundForTest(1 << 10)
	restoreInner := SwapInflatedReplyBoundForTest(2 << 10)
	require.Equal(t, 2<<10, InflatedReplyBound())
	restoreInner()
	require.Equal(t, 1<<10, InflatedReplyBound())
	restoreOuter()
	require.Equal(t, MaxInflatedReplyBytes, InflatedReplyBound())
}

// A body the transport inflated reads to its end within the bound of its status, and fails one byte
// past it, however the reads are cut. A body that came uncompressed has no bound.
func TestBoundInflatedReply(t *testing.T) {
	const bound = 1 << 10
	t.Cleanup(SwapInflatedReplyBoundForTest(bound))

	for _, tc := range []struct {
		name     string
		status   int
		size     int
		inflated bool
		within   bool
	}{
		{"a success at the bound", http.StatusOK, bound, true, true},
		{"a success past the bound", http.StatusOK, bound + 1, true, false},
		{"a redirect past the bound", http.StatusFound, bound + 1, true, false},
		{"a failed reply past a success's bound", http.StatusBadRequest, bound + 1, true, true},
		{"a failed reply at its own bound", http.StatusInternalServerError, MaxDecodedErrorBodyBytes, true, true},
		{"a failed reply past its own bound", http.StatusInternalServerError, MaxDecodedErrorBodyBytes + 1, true, false},
		{"an empty reply", http.StatusNoContent, 0, true, true},
		{"an uncompressed reply past the bound", http.StatusOK, 4 * bound, false, true},
	} {
		plain := bytes.Repeat([]byte("a"), tc.size)
		for cut, reader := range map[string]func(io.Reader) io.Reader{
			"whole reads":               func(r io.Reader) io.Reader { return r },
			"half reads":                iotest.HalfReader,
			"the end beside the last":   iotest.DataErrReader,
			"half, the end beside last": func(r io.Reader) io.Reader { return iotest.DataErrReader(iotest.HalfReader(r)) },
		} {
			t.Run(tc.name+"/"+cut, func(t *testing.T) {
				resp := &http.Response{StatusCode: tc.status, Uncompressed: tc.inflated, Body: io.NopCloser(reader(bytes.NewReader(plain)))}
				BoundInflatedReply(resp)
				body, err := io.ReadAll(resp.Body)
				if tc.within {
					require.NoError(t, err)
					require.True(t, bytes.Equal(plain, body))
					return
				}
				require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge)
				require.Less(t, len(body), tc.size)
				n, err := resp.Body.Read(make([]byte, 1))
				require.Zero(t, n)
				require.ErrorIs(t, err, fasthttp.ErrBodyTooLarge, "a body past its bound stays failed")
			})
		}
	}
}
