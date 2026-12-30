package performance

import (
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The index and the profiles are where a browser and go tool pprof ask for them.
func TestStartPprofServer_ServesTheProfiles(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	require.NoError(t, StartPprofServer(addr))
	require.Eventually(t, func() bool {
		conn, err := net.Dial("tcp", addr)
		return err == nil && conn.Close() == nil
	}, 5*time.Second, 10*time.Millisecond)

	const gzipped = "\x1f\x8b"
	for path, want := range map[string]string{
		"/debug/pprof":                   "Types of profiles available",
		"/debug/pprof/":                  "Types of profiles available",
		"/debug/pprof/allocs":            gzipped,
		"/debug/pprof/heap":              gzipped,
		"/debug/pprof/goroutine?debug=1": "goroutine profile: total",
		"/debug/pprof/cmdline":           os.Args[0],
		"/debug/pprof/symbol":            "num_symbols: 1",
	} {
		reply, err := http.Get("http://" + addr + path)
		require.NoError(t, err, path)
		body, err := io.ReadAll(reply.Body)
		require.NoError(t, err, path)
		require.NoError(t, reply.Body.Close(), path)
		require.Equal(t, http.StatusOK, reply.StatusCode, path)
		require.Contains(t, string(body), want, path)
	}
}
