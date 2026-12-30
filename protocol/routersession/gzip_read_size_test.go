package routersession

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// writeCountingConn counts the writes made to a connection.
type writeCountingConn struct {
	net.Conn
	writes *atomic.Int64
}

func (c writeCountingConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

// hexNoise is n hex digits, the same ones every run. gzip encodes them, to about half their size. It
// stores random bytes as they are, and a stored block is read in large pieces whatever the buffer.
func hexNoise(n int) []byte {
	source := rand.NewChaCha8([32]byte{1})
	out := make([]byte, n/2)
	_, _ = source.Read(out)
	return []byte(hex.EncodeToString(out))
}

// A large gzip reply over HTTP/2 is read in few enough pieces that the client does not write a
// WINDOW_UPDATE for every 4 KB of it.
func TestGunzip_OverHTTP2WritesFewWindowUpdates(t *testing.T) {
	plain := hexNoise(1 << 20)
	compressed := gzipBytes(t, plain)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(compressed)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	var writes atomic.Int64
	transport := &http.Transport{
		ForceAttemptHTTP2: true,
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // the test's own server
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return writeCountingConn{conn, &writes}, nil
		},
	}
	defer transport.CloseIdleConnections()

	fetch := func() *http.Response {
		req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
		require.NoError(t, err)
		req.Header.Set("Accept-Encoding", common.AcceptEncodingGzip)
		resp, err := transport.RoundTrip(req)
		require.NoError(t, err)
		require.Equal(t, 2, resp.ProtoMajor)
		return resp
	}
	// The first reply pays for the handshakes.
	for range 2 {
		writes.Store(0)
		resp := fetch()
		body, err := readHTTPResponseBody(resp)
		require.NoError(t, err)
		require.True(t, bytes.Equal(plain, body))
		require.NoError(t, resp.Body.Close())
	}
	require.Less(t, writes.Load(), int64(len(compressed)/(8<<10)),
		"client writes for a reply of %d compressed bytes", len(compressed))
}

// readSizes records the length of every read asked of a body.
type readSizes struct {
	io.Reader
	asked []int
}

func (r *readSizes) Read(p []byte) (int, error) {
	r.asked = append(r.asked, len(p))
	return r.Reader.Read(p)
}

// An inflater taken again reads only the reply it is given, whatever the one before it left unread:
// bytes past a broken stream, or past a limit.
func TestGunzip_AReusedInflaterStartsClean(t *testing.T) {
	large, small := hexNoise(200<<10), []byte(`{"jsonrpc":"2.0","id":1,"result":1}`)
	broken := gzipBytes(t, large)
	broken[len(broken)/2] ^= 0xFF
	for range 20 {
		_, err := gunzip(bytes.NewReader(gzipBytes(t, large)), 10)
		require.Error(t, err)
		body, err := gunzip(bytes.NewReader(gzipBytes(t, small)), 1<<20)
		require.NoError(t, err)
		require.Equal(t, string(small), string(body))

		_, err = gunzip(bytes.NewReader(broken), 1<<20)
		require.Error(t, err)
		body, err = gunzip(bytes.NewReader(gzipBytes(t, large)), 1<<20)
		require.NoError(t, err)
		require.True(t, bytes.Equal(large, body))
	}

	body := &readSizes{Reader: bytes.NewReader(gzipBytes(t, large))}
	_, err := gunzip(body, 1<<20)
	require.NoError(t, err)
	require.Equal(t, gzipReadBytes, body.asked[0])
}

// An inflater that waits in the pool does not keep the last reply's body reachable.
func TestGunzip_AWaitingInflaterHoldsNoBody(t *testing.T) {
	_, err := gunzip(bytes.NewReader(gzipBytes(t, []byte("x"))), 10)
	require.NoError(t, err)

	pooled := takeGzipInflater()
	defer gzipInflaters.Put(pooled)
	require.Zero(t, pooled.compressed.Buffered())
	require.Panics(t, func() { _, _ = pooled.compressed.ReadByte() }, "the buffer has no reader behind it")
}
