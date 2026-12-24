package chainlib

import (
	"errors"
	"net"
	"strings"

	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"
)

// The listeners were written on fiber v2, and v3 reads some requests and writes some replies another
// way. What is here keeps a listener's callers, and the nodes it relays to, from seeing the
// difference: every listener builds its app with newFiberApp, reads the path with requestPath and
// compresses replies with compressReply, not with fiber's own.

// listenerMethods are the HTTP methods a listener's routes are asked for, in the order an Allow header
// built by fiber lists them. fiber v3 also knows QUERY, which no interface serves: it is refused as
// any other method the framework does not know.
var listenerMethods = []string{
	fiber.MethodGet, fiber.MethodHead, fiber.MethodPost, fiber.MethodPut, fiber.MethodDelete,
	fiber.MethodConnect, fiber.MethodOptions, fiber.MethodTrace, fiber.MethodPatch,
}

// newFiberApp is a listener's fiber app.
//
//   - A request the server cannot read (a malformed head, a body over the limit) is answered by the
//     listener's error handler alone, as readFailure names it. fiber v3 runs the listener's middleware
//     on it first.
//   - A method outside listenerMethods gets a plain-text 400, unless the listener refuses it itself
//     (refuseUnknownMethods, refuseUnknownMethodsJSONRPC). fiber v3 answers it with 501.
//   - The trailer fields of a chunked request are dropped, however many: no listener reads one, and
//     fiber v3 refuses a request with more than 16.
//   - A fiber_flash cookie is the caller's own: fiber v3 would read it and clear it with a Set-Cookie.
//   - A reply written while the listener shuts down does not say Connection: close.
func newFiberApp(config fiber.Config) *fiber.App {
	config.RequestMethods = listenerMethods
	config.DisableFlashMessages = true
	app := fiber.New(config)

	known := make(map[string]struct{}, len(listenerMethods))
	for _, method := range listenerMethods {
		known[method] = struct{}{}
	}
	server := app.Server()
	server.CloseOnShutdown = false
	server.ErrorHandler = func(requestCtx *fasthttp.RequestCtx, err error) {
		fiberCtx := app.AcquireCtx(requestCtx)
		defer app.ReleaseCtx(fiberCtx)
		if app.ErrorHandler(fiberCtx, readFailure(err)) != nil {
			_ = fiberCtx.SendStatus(fiber.StatusInternalServerError)
		}
	}
	frameworkHandler := server.Handler
	server.Handler = func(requestCtx *fasthttp.RequestCtx) {
		if _, ok := known[string(requestCtx.Method())]; !ok {
			requestCtx.SetStatusCode(fiber.StatusBadRequest)
			requestCtx.SetBodyString("Invalid http method")
			return
		}
		if header := &requestCtx.Request.Header; len(header.PeekTrailerKeys()) > 0 {
			header.Del(fiber.HeaderTrailer)
		}
		frameworkHandler(requestCtx)
	}
	return app
}

// readFailure is the error a listener's error handler is given for a request the server could not
// read. A transfer coding the server does not know is a request it cannot read, 400 like any other:
// fiber v3 makes it a 501, which the error handlers would report as a fault of the router's.
func readFailure(err error) *fiber.Error {
	var headersTooLarge *fasthttp.ErrSmallBuffer
	var opErr *net.OpError
	var netErr net.Error
	switch {
	case errors.As(err, &headersTooLarge):
		return fiber.ErrRequestHeaderFieldsTooLarge
	case errors.As(err, &opErr) && opErr.Timeout():
		return fiber.ErrRequestTimeout
	case errors.As(err, &netErr):
		return fiber.ErrBadGateway
	case errors.Is(err, fasthttp.ErrBodyTooLarge):
		return fiber.ErrRequestEntityTooLarge
	case strings.Contains(err.Error(), "timeout"):
		return fiber.ErrRequestTimeout
	}
	return fiber.NewError(fiber.StatusBadRequest, err.Error())
}

// requestPath is the request's path as the client sent it, the one a relay is matched and sent with.
// Since fiber v3, Ctx.Path and Ctx.Params give a normalized one: %41 is A, %2f is %2F, and /a/../b
// is /b.
func requestPath(c fiber.Ctx) string {
	return string(c.Request().URI().PathOriginal())
}

// requestPathBelowRoot is requestPath without its leading slash, "" for the root: what the "/*" route
// matched.
func requestPathBelowRoot(c fiber.Ctx) string {
	path := c.Request().URI().PathOriginal()
	if len(path) < 2 {
		return ""
	}
	return string(path[1:])
}

// pathIsAsSent reports whether the path fiber matched the routes with is the one the client sent. When
// it is not (/%77s or /x/../ws for /ws, // for /), a route of one path leaves the request to the "/*"
// route.
func pathIsAsSent(c fiber.Ctx) bool {
	sent := requestPath(c)
	return c.Path() == sent && (sent == "/" || strings.Trim(sent, "/") != "")
}

// getAsSent registers handler for GET and HEAD of path, compared with the path as the client sent it. As
// with any route, neither case nor trailing slashes count. fiber v3 rewrites the escapes in a request's
// path and removes its dot segments before it looks for a route, so it does not find a route whose own
// path has one of them: the second handler does, comparing as fiber would.
func getAsSent(app *fiber.App, path string, handler fiber.Handler) {
	app.Get(path, func(c fiber.Ctx) error {
		if !pathIsAsSent(c) {
			return c.Next()
		}
		return handler(c)
	})
	if !strings.ContainsAny(path, "%.") {
		return
	}
	// A route starts with a slash, given one or not, and a backslash in it is an escape character.
	route := lowerASCII(fiber.RemoveEscapeChar("/" + strings.TrimRight(strings.TrimPrefix(path, "/"), "/")))
	app.Use(func(c fiber.Ctx) error {
		reads := c.Method() == fiber.MethodGet || c.Method() == fiber.MethodHead
		if !reads || lowerASCII(strings.TrimRight(requestPath(c), "/")) != route {
			return c.Next()
		}
		return handler(c)
	})
}

// lowerASCII lowers A to Z and no other letter, as fiber does with the paths it compares. strings.ToLower
// and strings.EqualFold take the Kelvin sign for a k.
func lowerASCII(path string) string {
	lower := []byte(path)
	for i, b := range lower {
		if 'A' <= b && b <= 'Z' {
			lower[i] = b + 'a' - 'A'
		}
	}
	return string(lower)
}

// setReplyStatus sets the status a node, or the relay, gave the reply. fiber.Ctx.Status turns one outside
// 100 to 999 into 500 since fiber v3.
func setReplyStatus(c fiber.Ctx, status int) {
	c.Response().SetStatusCode(status)
}

// compressReply is a middleware that compresses the reply in the coding the request's Accept-Encoding
// allows, br before gzip before deflate before zstd, at each one's fastest level. A reply it leaves as
// it is, because it is short or already encoded, gets no header of it.
func compressReply() fiber.Handler {
	compress := fasthttp.CompressHandlerBrotliLevel(func(*fasthttp.RequestCtx) {}, fasthttp.CompressBrotliBestSpeed, fasthttp.CompressBestSpeed)
	return func(c fiber.Ctx) error {
		if err := c.Next(); err != nil {
			return err
		}
		compress(c.RequestCtx())
		return nil
	}
}
