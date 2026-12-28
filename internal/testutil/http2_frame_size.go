package testutil

import (
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

// AnnouncedMaxFrameSize returns the largest HTTP/2 frame a client asks its server to send: the
// MAX_FRAME_SIZE in the SETTINGS frame that opens the connection, or the protocol's 16 KiB when the
// frame names none. send gets the server's address and makes one request to it. The server speaks TLS
// when serverTLS is set, and closes the connection after the SETTINGS frame, so the request itself
// fails.
func AnnouncedMaxFrameSize(t testing.TB, serverTLS *tls.Config, send func(address string)) uint32 {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	if serverTLS != nil {
		serverTLS = serverTLS.Clone()
		serverTLS.NextProtos = []string{"h2"}
		listener = tls.NewListener(listener, serverTLS)
	}
	defer listener.Close()

	announced := make(chan uint32, 1)
	go func() {
		defer close(announced)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(conn, make([]byte, len(http2.ClientPreface))); err != nil {
			return
		}
		frame, err := http2.NewFramer(conn, conn).ReadFrame()
		if err != nil {
			return
		}
		settings, ok := frame.(*http2.SettingsFrame)
		if !ok {
			return
		}
		size, named := settings.Value(http2.SettingMaxFrameSize)
		if !named {
			size = 16 << 10
		}
		announced <- size
	}()

	send(listener.Addr().String())
	_ = listener.Close() // a client that never connected leaves the server in Accept
	size, ok := <-announced
	require.True(t, ok, "the client opened no HTTP/2 connection with a SETTINGS frame")
	return size
}
