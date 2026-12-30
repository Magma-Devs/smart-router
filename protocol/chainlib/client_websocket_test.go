package chainlib

import (
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

// The handler runs once the request that opened the connection is gone, so what it reads of the request
// is a copy made before the upgrade.
func TestUpgradeToWebSocket_TheHandlerReadsTheHandshake(t *testing.T) {
	app := newFiberApp(fiber.Config{})
	served := make(chan *clientWebSocket, 1)
	app.Get("/ws", func(c fiber.Ctx) error {
		c.Locals("stored", 7)
		return upgradeToWebSocket(func(client *clientWebSocket) {
			served <- client
			_, _, _ = client.ReadMessage() // until the client leaves
		})(c)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = app.Listener(ln) }()
	t.Cleanup(func() { _ = app.ShutdownWithTimeout(time.Second) })

	conn, _, err := websocket.DefaultDialer.Dial("ws://"+ln.Addr().String()+"/ws", http.Header{"X-Twice": {"first", "last"}})
	require.NoError(t, err)
	defer conn.Close()
	client := <-served
	require.Equal(t, 7, client.Locals("stored"))
	require.Nil(t, client.Locals("absent"))
	require.Equal(t, "last", client.Headers("X-Twice"))
	require.Empty(t, client.Headers("X-Absent"))
}

func TestClientWebSocket_TheConnectionIsGoneOnceTheHandlerReturns(t *testing.T) {
	client, conn := &clientWebSocket{}, &websocket.Conn{}
	client.serve(conn, func(served *clientWebSocket) { require.Same(t, conn, served.Conn) })
	require.Nil(t, client.Conn)
	require.Panics(t, func() { client.serve(conn, func(*clientWebSocket) { panic("handler") }) })
	require.Nil(t, client.Conn)
}
