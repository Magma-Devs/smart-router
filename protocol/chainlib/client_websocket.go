package chainlib

import (
	fasthttpws "github.com/fasthttp/websocket"
	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"
)

// clientWebSocket is a client's WebSocket connection, with what the listener's handlers read of the
// request that opened it, copied before the upgrade: that request is gone once the connection is the
// handler's.
type clientWebSocket struct {
	*fasthttpws.Conn
	locals  map[string]any
	headers map[string]string
}

// Locals is the value a handler before the upgrade stored under key (fiber.Ctx.Locals), nil for none.
func (c *clientWebSocket) Locals(key string) any {
	return c.locals[key]
}

// Headers is the handshake's header name, its last line when it was sent as several, "" for none.
func (c *clientWebSocket) Headers(name string) string {
	return c.headers[name]
}

// serve hands conn to handler, whose it is until it returns: fasthttp gives its buffers to other clients
// then, so a use of c after that panics rather than reach one of them.
func (c *clientWebSocket) serve(conn *fasthttpws.Conn, handler func(*clientWebSocket)) {
	c.Conn = conn
	defer func() { c.Conn = nil }()
	handler(c)
}

// isWebSocketUpgrade reports whether the client asked to upgrade to the WebSocket protocol.
func isWebSocketUpgrade(c fiber.Ctx) bool {
	return fasthttpws.FastHTTPIsWebSocketUpgrade(c.RequestCtx())
}

// upgradeToWebSocket answers a WebSocket handshake and hands the connection to handler, which owns it
// until it returns. A handshake that cannot be answered is fiber.ErrUpgradeRequired.
func upgradeToWebSocket(handler func(*clientWebSocket)) fiber.Handler {
	upgrader := fasthttpws.FastHTTPUpgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin:     func(*fasthttp.RequestCtx) bool { return true },
	}
	return func(c fiber.Ctx) error {
		client := &clientWebSocket{locals: map[string]any{}, headers: map[string]string{}}
		c.RequestCtx().VisitUserValues(func(key []byte, value any) {
			client.locals[string(key)] = value
		})
		for name, value := range c.RequestCtx().Request.Header.All() {
			client.headers[string(name)] = string(value)
		}
		if err := upgrader.Upgrade(c.RequestCtx(), func(conn *fasthttpws.Conn) { client.serve(conn, handler) }); err != nil {
			return fiber.ErrUpgradeRequired
		}
		return nil
	}
}
