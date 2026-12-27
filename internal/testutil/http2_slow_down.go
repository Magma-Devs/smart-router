package testutil

import (
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

// RealHTTP2SlowDown is the error Go's own HTTP/2 client returns for a POST to a server that answers
// the request's headers with answer and closes the connection: the text the router's HTTP senders
// get, not one written by hand. answer writes the server's frame, such as a RST_STREAM or a GOAWAY
// carrying ENHANCE_YOUR_CALM; stream 1 is the request's.
func RealHTTP2SlowDown(t testing.TB, answer func(framer *http2.Framer)) error {
	t.Helper()
	certificateServer := httptest.NewUnstartedServer(nil)
	certificateServer.EnableHTTP2 = true
	certificateServer.StartTLS() // only for its certificate
	tlsConfig := certificateServer.TLS.Clone()
	certificateServer.Close()
	tlsConfig.NextProtos = []string{"h2"}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	served := make(chan struct{})
	go func() {
		defer close(served)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := io.ReadFull(conn, make([]byte, len(http2.ClientPreface))); err != nil {
			return
		}
		framer := http2.NewFramer(conn, conn)
		if err := framer.WriteSettings(); err != nil {
			return
		}
		for {
			frame, err := framer.ReadFrame()
			if err != nil {
				return
			}
			switch frame := frame.(type) {
			case *http2.SettingsFrame:
				if !frame.IsAck() {
					_ = framer.WriteSettingsAck()
				}
			case *http2.HeadersFrame:
				answer(framer)
				time.Sleep(50 * time.Millisecond) // the client reads the frame before the connection closes
				return
			}
		}
	}()

	transport := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{InsecureSkipVerify: true}} //nolint:gosec // a test server's self-signed certificate
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	response, err := client.Post("https://"+listener.Addr().String()+"/", "application/json",
		strings.NewReader(`{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x01"],"id":1}`))
	if response != nil {
		_ = response.Body.Close()
	}
	require.Error(t, err, "the server asked the client to slow down, so the request must fail")
	<-served
	return err
}
