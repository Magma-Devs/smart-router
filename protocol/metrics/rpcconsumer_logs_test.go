package metrics

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
	websocket2 "github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type WebSocketError struct {
	ErrorReceived string `json:"Error_Received"`
}

type ErrorData struct {
	GUID   string `json:"Error_GUID"`
	Error1 string `json:"Error"`
}

func TestGetUniqueGuidResponseForError(t *testing.T) {
	plog, err := NewRPCConsumerLogs(nil, nil, nil)
	assert.Nil(t, err)

	responseError := errors.New("response error")

	errorMsg := plog.GetUniqueGuidResponseForError(responseError, "msgSeed")

	errObject := &ErrorData{}

	err = json.Unmarshal([]byte(errorMsg), errObject)
	assert.Nil(t, err)
	assert.Equal(t, errObject.GUID, "msgSeed")
	assert.Equal(t, errObject.Error1, "response error")
}

func TestGetUniqueGuidResponseDeterministic(t *testing.T) {
	requireLogStateRestored(t, "the same error gets the same reply", testGetUniqueGuidResponseDeterministic)
}

func testGetUniqueGuidResponseDeterministic(t *testing.T) {
	plog, err := NewRPCConsumerLogs(nil, nil, nil)
	assert.Nil(t, err)

	responseError := errors.New("response error")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	utils.SetGlobalLoggingLevel("fatal") // prevent spam.
	errorMsg := plog.GetUniqueGuidResponseForError(responseError, "msgSeed")

	for i := 1; i < 10000; i++ {
		err := plog.GetUniqueGuidResponseForError(responseError, "msgSeed")

		assert.Equal(t, err, errorMsg)
	}
}

// A request's lines are found with the line filter |= "\"GUID\":\"<id>\"". The error-masking
// line carries the GUID it is handed under GUID, byte for byte as the request's other lines render
// it from the request's GUID or its context, and keeps msgSeed. The line is debug.
func TestGetUniqueGuidResponseForError_LogsTheGUID(t *testing.T) {
	utils.SetGlobalLoggingLevel("debug")
	// The debug ring gets the same fields as the stderr sink, and reading it does not
	// depend on which stderr logger is installed.
	utils.EnableDebugLogBuffer(100)
	t.Cleanup(utils.DisableDebugLogBuffer)

	const guid uint64 = 7698754902243305216
	plog, err := NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	plog.GetUniqueGuidResponseForError(errors.New("no upstream answered"), strconv.FormatUint(guid, 10))
	// The forms a listener's request line uses: the GUID itself, and the context carrying it.
	utils.FormatError("request line", nil, utils.LogAttr("GUID", guid))
	utils.FormatError("request line from the context", nil, utils.LogAttr("GUID", utils.WithUniqueIdentifier(context.Background(), guid)))

	lines := map[string]string{}
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		record := map[string]any{}
		require.NoError(t, json.Unmarshal(line, &record))
		message, _ := record["message"].(string)
		lines[message] = string(line)
	}
	filter := `"GUID":"` + strconv.FormatUint(guid, 10) + `"`
	for _, message := range []string{"UniqueGuidResponseForError", "request line", "request line from the context"} {
		require.Contains(t, lines, message)
		require.Contains(t, lines[message], filter, "the %q line", message)
	}
	require.Contains(t, lines["UniqueGuidResponseForError"], `"msgSeed":"`+strconv.FormatUint(guid, 10)+`"`)
	require.Contains(t, lines["UniqueGuidResponseForError"], `"level":"debug"`)
}

// MAG-5200: an error no row classifies, here a broken pipe on a POST, reaches the caller through
// this envelope. The reply names no address, neither the node's url, host and IP nor the router's
// own pod address, and keeps the kind of failure; the line logged under the request's GUID keeps the
// full text.
func TestGetUniqueGuidResponseForError_NamesNoAddress(t *testing.T) {
	utils.EnableDebugLogBuffer(100)
	t.Cleanup(utils.DisableDebugLogBuffer)
	brokenPipe := fmt.Errorf("http request failed: %w", &url.Error{Op: "Post", URL: "https://node.example.com/v2/SECRETKEY", Err: &net.OpError{
		Op: "write", Net: "tcp",
		Source: &net.TCPAddr{IP: net.ParseIP("10.42.1.188"), Port: 58708},
		Addr:   &net.TCPAddr{IP: net.ParseIP("203.0.113.7"), Port: 443},
		Err:    os.NewSyscallError("write", syscall.EPIPE),
	}})
	plog, err := NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)

	reply := &ErrorData{}
	require.NoError(t, json.Unmarshal([]byte(plog.GetUniqueGuidResponseForError(brokenPipe, "5200")), reply))
	require.Equal(t, `http request failed: Post "[address]": write tcp [address]->[address]: write: broken pipe`, reply.Error1)

	var logged string
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		if strings.Contains(string(line), `"message":"UniqueGuidResponseForError"`) {
			logged = string(line)
		}
	}
	for _, kept := range []string{"node.example.com", "10.42.1.188:58708", "203.0.113.7:443", "broken pipe"} {
		require.Contains(t, logged, kept, "the log line keeps the full text")
	}
}

func TestAnalyzeWebSocketErrorAndWriteMessage(t *testing.T) {
	app := fiber.New()

	app.Get("/", websocket.New(func(c *websocket.Conn) {
		mt, _, _ := c.ReadMessage()
		plog, _ := NewRPCConsumerLogs(nil, nil, nil)
		responseError := errors.New("response error")
		formatterMsg := plog.AnalyzeWebSocketErrorAndGetFormattedMessage(c.LocalAddr().String(), responseError, "seed", "", "rpcType", 1*time.Millisecond)
		assert.NotNil(t, formatterMsg)
		c.WriteMessage(mt, formatterMsg)
	}))

	// Bind before serving so the port is known and the bind error is not swallowed:
	// a hardcoded port silently loses the race to anything else holding it, and the
	// dial then fails or hangs against the wrong server.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Error listening: %s", err)
	}
	go func() {
		if err := app.Listener(ln); err != nil {
			utils.FormatError("can't listen in unitests", err, utils.Attribute{Key: "address", Value: ln.Addr().String()})
		}
	}()
	defer func() {
		app.Shutdown()
	}()
	url := "ws://" + ln.Addr().String() + "/"
	dialer := &websocket2.Dialer{}
	conn, _, err := dialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("Error dialing websocket connection: %s", err)
	}
	defer conn.Close()

	err = conn.WriteMessage(websocket.TextMessage, []byte("test"))
	if err != nil {
		t.Fatalf("Error writing message to websocket connection: %s", err)
	}

	_, response, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("Error reading message from websocket connection: %s", err)
	}

	errObject := &WebSocketError{}

	err = json.Unmarshal(response, errObject)
	assert.Nil(t, err)

	errData := &ErrorData{}
	err = json.Unmarshal([]byte(errObject.ErrorReceived), errData)
	assert.Nil(t, err)
	assert.Equal(t, errData.GUID, "seed")
}

// captureStderr swaps os.Stderr with a pipe while fn runs, returning what was
// written. Required because utils.Format* logs via the global zerolog
// logger bound to os.Stderr at SetGlobalLoggingLevel() time, and is not safe
// for parallel tests (os.Stderr is process-global).
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	origStderr := os.Stderr
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stderr = w

	var buf bytes.Buffer
	done := make(chan struct{})
	go func() {
		io.Copy(&buf, r)
		close(done)
	}()

	fn()

	w.Close()
	<-done
	r.Close()
	os.Stderr = origStderr
	return buf.String()
}

// requireLogStateRestored runs body as a subtest, then requires the process's log state to be the
// package's: debug, as text, with the /debug/logs buffer off. All three are process-wide, and the
// tests after this one log under whatever it leaves.
func requireLogStateRestored(t *testing.T, name string, body func(t *testing.T)) {
	t.Helper()
	t.Run(name, body)
	require.True(t, utils.IsDebugEnabled(), "the test left the process above debug")
	require.False(t, utils.JsonFormat, "the test left the process logging JSON")
	utils.FormatInfo("log state probe")
	require.Empty(t, utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0), "the test left the /debug/logs buffer on")
}

// TestSetGlobalLoggingLevel_VolumeChangesAcrossLevels backfills MAG-1872 item
// 7: --log-level info/debug/warn parametrization. Existing tests in this file
// only exercise "fatal". This asserts that FormatLog's early-return
// optimization filters lower-severity messages at higher levels, and emits
// them at lower levels.
func TestSetGlobalLoggingLevel_VolumeChangesAcrossLevels(t *testing.T) {
	requireLogStateRestored(t, "each level", testSetGlobalLoggingLevel_VolumeChangesAcrossLevels)
}

func testSetGlobalLoggingLevel_VolumeChangesAcrossLevels(t *testing.T) {
	origFormat := utils.JsonFormat
	utils.JsonFormat = true // JSON output is easier to grep deterministically
	t.Cleanup(func() {
		utils.JsonFormat = origFormat
		utils.SetGlobalLoggingLevel("debug") // utils' package default
	})

	const (
		debugMarker = "level-test-debug-marker"
		infoMarker  = "level-test-info-marker"
		warnMarker  = "level-test-warning-marker"
	)

	cases := []struct {
		level     string
		wantDebug bool
		wantInfo  bool
		wantWarn  bool
	}{
		{level: "debug", wantDebug: true, wantInfo: true, wantWarn: true},
		{level: "info", wantDebug: false, wantInfo: true, wantWarn: true},
		{level: "warn", wantDebug: false, wantInfo: false, wantWarn: true},
	}

	for _, tc := range cases {
		t.Run(tc.level, func(t *testing.T) {
			out := captureStderr(t, func() {
				utils.SetGlobalLoggingLevel(tc.level)
				utils.FormatDebug(debugMarker)
				utils.FormatInfo(infoMarker)
				utils.FormatWarning(warnMarker, nil)
			})
			assert.Equal(t, tc.wantDebug, strings.Contains(out, debugMarker),
				"debug visibility wrong at level=%s, output=%s", tc.level, out)
			assert.Equal(t, tc.wantInfo, strings.Contains(out, infoMarker),
				"info visibility wrong at level=%s, output=%s", tc.level, out)
			assert.Equal(t, tc.wantWarn, strings.Contains(out, warnMarker),
				"warn visibility wrong at level=%s, output=%s", tc.level, out)
		})
	}
}

// TestSetGlobalLoggingLevel_TextVsJsonFormat backfills MAG-1872 item 8:
// --log-format text|json flag. The flag is wired at
// protocol/rpcsmartrouter/rpcsmartrouter.go and consumed via utils.JsonFormat,
// which gates the writer choice in SetGlobalLoggingLevel. This asserts that
// the produced output is JSON-parseable iff JsonFormat=true.
func TestSetGlobalLoggingLevel_TextVsJsonFormat(t *testing.T) {
	requireLogStateRestored(t, "each format", testSetGlobalLoggingLevel_TextVsJsonFormat)
}

func testSetGlobalLoggingLevel_TextVsJsonFormat(t *testing.T) {
	origFormat := utils.JsonFormat
	t.Cleanup(func() {
		utils.JsonFormat = origFormat
		utils.SetGlobalLoggingLevel("debug") // utils' package default
	})

	const marker = "format-test-marker"

	cases := []struct {
		name string
		json bool
	}{
		{name: "json_format", json: true},
		{name: "text_format", json: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			utils.JsonFormat = tc.json
			out := captureStderr(t, func() {
				utils.SetGlobalLoggingLevel("info")
				utils.FormatInfo(marker)
			})

			var markerLine string
			for _, line := range strings.Split(out, "\n") {
				if strings.Contains(line, marker) {
					markerLine = line
					break
				}
			}
			require.NotEmpty(t, markerLine, "marker line not captured, output=%s", out)

			var parsed map[string]interface{}
			err := json.Unmarshal([]byte(markerLine), &parsed)
			if tc.json {
				require.NoError(t, err, "json format must produce parseable JSON, line=%s", markerLine)
				assert.Equal(t, "info", parsed["level"], "json format must carry structured level field")
				assert.Equal(t, marker, parsed["message"], "json format must carry structured message field")
			} else {
				require.Error(t, err, "text format must NOT parse as JSON, line=%s", markerLine)
				assert.Contains(t, markerLine, "INF",
					"console format must contain abbreviated level marker, line=%s", markerLine)
			}
		})
	}
}

// TestFormat_GUIDAttachedToNormalLogPaths backfills MAG-1872 item 9: GUID
// presence in non-error log lines. Existing tests assert Error_GUID in error
// JSON only; this asserts that utils.LogAttr("GUID", ctx) on an Info log
// surfaces the GUID as a top-level field via utils.StrValueForLog's GUID
// extraction path (utils/log.go:182).
func TestFormat_GUIDAttachedToNormalLogPaths(t *testing.T) {
	requireLogStateRestored(t, "an info line", testFormat_GUIDAttachedToNormalLogPaths)
}

func testFormat_GUIDAttachedToNormalLogPaths(t *testing.T) {
	origFormat := utils.JsonFormat
	utils.JsonFormat = true
	t.Cleanup(func() {
		utils.JsonFormat = origFormat
		utils.SetGlobalLoggingLevel("debug") // utils' package default
	})

	const (
		testGUID uint64 = 0xDEADBEEFCAFE
		marker          = "guid-on-normal-path-marker"
	)
	ctx := utils.WithUniqueIdentifier(context.Background(), testGUID)

	out := captureStderr(t, func() {
		utils.SetGlobalLoggingLevel("info")
		utils.FormatInfo(marker, utils.LogAttr("GUID", ctx))
	})

	var markerLine string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, marker) {
			markerLine = line
			break
		}
	}
	require.NotEmpty(t, markerLine, "marker line not captured, output=%s", out)

	var parsed map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(markerLine), &parsed),
		"info log must be JSON parseable, line=%s", markerLine)

	// StrValueForLog stringifies the GUID via strconv.FormatUint(guid, 10).
	guidStr, ok := parsed["GUID"].(string)
	require.True(t, ok, "GUID field must be a string in JSON output, got %T (line=%s)", parsed["GUID"], markerLine)
	assert.Equal(t, "244837814094590", guidStr,
		"GUID field must equal decimal-stringified context GUID")

	// Contrast with the error-path tests above which look for Error_GUID; the
	// normal-path key is the literal "GUID".
	_, hasErrorGUID := parsed["Error_GUID"]
	assert.False(t, hasErrorGUID, "normal-path log must not carry Error_GUID field")
}

// MAG-3330: every client-facing error envelope is built here, so an upstream
// node-url's api key must not survive into it. The router runs with
// ReturnMaskedErrors="false" (no -ldflags sets it), which is the branch that
// copies the error text into the response, so that is the branch under test.
func TestGetUniqueGuidResponseForError_RedactsUpstreamURL(t *testing.T) {
	requireLogStateRestored(t, "the envelope", testGetUniqueGuidResponseForError_RedactsUpstreamURL)
}

func testGetUniqueGuidResponseForError_RedactsUpstreamURL(t *testing.T) {
	require.Equal(t, "false", ReturnMaskedErrors, "the unmasked branch is the shipped default")

	plog, err := NewRPCConsumerLogs(nil, nil, nil)
	require.Nil(t, err)
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	utils.SetGlobalLoggingLevel("fatal") // this path logs the error too; keep the output quiet

	const secret = "AbC123SecretKey"
	// The exact shape net/http produces: Go masks only the userinfo password, so
	// a key in the path reaches us intact.
	transportErr := fmt.Errorf("http request failed: %w", &url.Error{
		Op:  "Post",
		URL: "https://eth-mainnet.example.com/v2/" + secret,
		Err: errors.New("connection reset by peer"),
	})
	require.Contains(t, transportErr.Error(), secret, "precondition: the raw error carries the key")

	envelope := plog.GetUniqueGuidResponseForError(transportErr, "msgSeed")

	assert.NotContains(t, envelope, secret)

	errObject := &ErrorData{}
	require.Nil(t, json.Unmarshal([]byte(envelope), errObject))
	assert.Equal(t, "msgSeed", errObject.GUID)
	// The cause survives. The host goes too since MAG-5200: the reply names no address, and
	// Router-Provider-Address names the providers that were tried.
	assert.NotContains(t, errObject.Error1, "eth-mainnet.example.com")
	assert.Contains(t, errObject.Error1, "connection reset by peer")
}
