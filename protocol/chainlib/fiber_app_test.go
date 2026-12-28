package chainlib

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// What newFiberApp keeps of fiber v2 on a request is pinned on the listeners, by TestListeners_WireGolden.

func TestPathIsAsSent(t *testing.T) {
	app := newFiberApp(fiber.Config{})
	app.Use(func(c fiber.Ctx) error { return c.SendString(strconv.FormatBool(pathIsAsSent(c))) })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = app.Listener(ln) }()
	t.Cleanup(func() { _ = app.ShutdownWithTimeout(time.Second) })
	for path, want := range map[string]string{
		"/": "true", "/ws": "true", "/WS": "true", "/ws/": "true", "/ws?x=%77": "true",
		"//": "false", "///": "false", "/%77s": "false", "/x/../ws": "false", "/./ws": "false",
	} {
		_, got, _ := strings.Cut(exchangeRaw(t, ln.Addr().String(), "GET "+path+" HTTP/1.1\r\nHost: router\r\n\r\n"), "\n\n")
		require.Equal(t, want, got, path)
	}
}

// A listener answers its health-check-path as it was configured and asked for. An escape or a dot segment
// in it is part of the path, and the path it stands for is another one, left to the listener's own routes.
func TestHealthCheckPath_IsMatchedAsSent(t *testing.T) {
	for _, tc := range []struct {
		configured    string
		health, other []string
	}{
		{
			"/router/health",
			[]string{"GET /router/health", "HEAD /router/health", "GET /Router/HEALTH/", "GET /router/health?x=1"},
			[]string{"POST /router/health", "GET /router/healt%68", "GET /x/../router/health", "GET //router/health"},
		},
		{
			"/health%2fz",
			[]string{"GET /health%2fz", "HEAD /health%2fz", "GET /HEALTH%2FZ", "GET /Health%2fz//", "GET /health%2fz?x=1"},
			[]string{"POST /health%2fz", "GET /health/z", "GET /x/../health%2fz", "GET //health%2fz"},
		},
		{"%7Ehealth", []string{"GET /%7Ehealth", "HEAD /%7ehealth/"}, []string{"GET /~health", "PUT /%7Ehealth"}},
		{"/health/./x", []string{"GET /health/./x", "HEAD /health/./X"}, []string{"GET /health/x", "POST /health/./x"}},
		{"/health.txt", []string{"GET /health.txt", "HEAD /Health.txt/"}, []string{"GET /health%2Etxt", "POST /health.txt"}},
		{"/AzK%2f//", []string{"GET /aZk%2f"}, []string{"GET /az\u212a%2f", "GET //azk%2f"}},
		{"//health.x", []string{"GET //health.x"}, []string{"GET /health.x"}},
		{`/health\%2fz`, []string{"GET /health%2fz"}, []string{`GET /health\%2fz`}},
	} {
		app := createAndSetupBaseAppListener(common.CmdFlags{}, tc.configured, alwaysHealthyReporter{}, false)
		app.Use(func(c fiber.Ctx) error { return c.SendStatus(http.StatusTeapot) })
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		go func() { _ = app.Listener(ln) }()
		t.Cleanup(func() { _ = app.ShutdownWithTimeout(time.Second) })

		for want, requests := range map[int][]string{http.StatusOK: tc.health, http.StatusTeapot: tc.other} {
			for _, request := range requests {
				conn, err := net.Dial("tcp", ln.Addr().String())
				require.NoError(t, err)
				require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
				_, err = io.WriteString(conn, request+" HTTP/1.1\r\nHost: router\r\nContent-Length: 0\r\n\r\n")
				require.NoError(t, err)
				method, _, _ := strings.Cut(request, " ")
				reply, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: method})
				require.NoError(t, err)
				require.NoError(t, reply.Body.Close())
				require.NoError(t, conn.Close())
				require.Equal(t, want, reply.StatusCode, "%s, configured %s", request, tc.configured)
			}
		}
	}
}

func TestReadFailure(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want *fiber.Error
	}{
		{&fasthttp.ErrSmallBuffer{}, fiber.ErrRequestHeaderFieldsTooLarge}, // as fasthttp hands it to the error handler
		{&net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, fiber.ErrRequestTimeout},
		{&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}, fiber.ErrBadGateway},
		{fasthttp.ErrBodyTooLarge, fiber.ErrRequestEntityTooLarge},
		{errors.New("read timeout"), fiber.ErrRequestTimeout},
		{errors.New("cannot find whitespace in the first line"), fiber.NewError(fiber.StatusBadRequest, "cannot find whitespace in the first line")},
	} {
		require.Equal(t, tc.want, readFailure(tc.err), "%v", tc.err)
	}
}

// A request in flight when the listener begins to shut down gets the reply it would have got: no
// Connection: close, which fiber v3 adds.
func TestNewFiberApp_AReplyDuringShutdownIsNotMarkedClose(t *testing.T) {
	app := newFiberApp(fiber.Config{})
	arrived, answer := make(chan struct{}), make(chan struct{})
	app.Get("/", func(c fiber.Ctx) error {
		close(arrived)
		<-answer
		return c.SendString("ok")
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = app.Listener(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: router\r\n\r\n")
	require.NoError(t, err)
	<-arrived
	stopped := make(chan error, 1)
	go func() { stopped <- app.ShutdownWithTimeout(5 * time.Second) }()
	require.Eventually(t, func() bool {
		probe, err := net.Dial("tcp", ln.Addr().String())
		if err == nil {
			_ = probe.Close()
		}
		return err != nil
	}, 3*time.Second, 5*time.Millisecond, "the shutdown never closed the listening socket")
	close(answer)

	reply, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	require.NoError(t, reply.Body.Close())
	require.Equal(t, http.StatusOK, reply.StatusCode)
	require.False(t, reply.Close, "the reply says Connection: close")
	require.NoError(t, <-stopped)
}
