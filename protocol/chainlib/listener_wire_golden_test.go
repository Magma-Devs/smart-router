package chainlib

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// TestListeners_WireGolden pins what the web framework decides on each HTTP listener: the route a path
// and a method reach, what of the request the relay is handed, and the reply's head as it is sent. The
// file was recorded on fiber v2, so it holds what a change of framework must keep.
// Regenerate with -update-listener-golden only for a change meant to be client-visible.
func TestListeners_WireGolden(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const call = `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`
	const upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
	answer := func(status int, body string, headers ...pairingtypes.Metadata) *common.RelayResult {
		return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(body), Metadata: headers}, StatusCode: status}
	}
	short := answer(http.StatusOK, `{"result":"0x1"}`)
	failed := &common.RelayResult{ClientFacing: &common.ClientFacingError{UpstreamStatus: 42, UpstreamBody: []byte("{}"), RouterErrorCode: 1, RouterErrorName: "TEST"}}
	long := answer(http.StatusOK, `{"result":"`+strings.Repeat("0123456789", 100)+`"}`, pairingtypes.Metadata{Name: "ETag", Value: `"node"`})
	var trailers strings.Builder
	for i := range 20 {
		fmt.Fprintf(&trailers, "X-T%d: 1\r\n", i)
	}
	requests := []struct {
		name, line, headers, body string
		relayed                   *common.RelayResult
	}{
		// The path goes to the routes and to the relay as the client sent it.
		{"a path with escapes", "POST /%41bc/d%2fe?x=%41", "", call, short},
		{"a path with dots", "POST /a/./b/../c", "", call, short},
		{"a path with two slashes in it", "POST //a//b", "", call, short},
		{"a path of two slashes", "GET //", "", "", short},
		{"the health path escaped", "GET /router/%68ealth", "", "", short},
		{"the health path with dots", "GET /router/x/../health", "", "", short},
		{"the favicon path escaped", "GET /favicon%2Eico", "", "", short},
		{"a write to the favicon path escaped", "POST /favicon%2Eico", "", call, short},
		{"the WebSocket path escaped", "GET /%77s", "", "", short},
		// A method no listener serves, one fiber v3 knows and one it does not.
		{"QUERY", "QUERY /a", "", call, short},
		{"PROPFIND", "PROPFIND /a", "", call, short},
		// A request the server cannot read is answered by the listener's error handler alone.
		{"an unknown transfer coding", "POST /a", "Origin: https://app.example\r\nTransfer-Encoding: foo\r\n", "", short},
		{"a body over the limit", "POST /a", "Origin: https://app.example\r\nContent-Length: 5000000\r\n", "", short},
		{"a header without a colon", "POST /a", "Origin: https://app.example\r\nno colon\r\n", "", short},
		// What the framework would read or write for itself.
		{"a cookie of fiber's name", "POST /a", "Cookie: fiber_flash=80\r\n", call, short},
		{"20 trailers", "POST /a", "Transfer-Encoding: chunked\r\n", "2\r\n{}\r\n0\r\n" + trailers.String() + "\r\n", short},
		{"a node's status below 100", "POST /a", "", call, answer(42, "{}")},
		{"a failed relay with a status below 100", "POST /a", "", call, failed},
		{"a node's header with a space in its name", "POST /a", "", call, answer(http.StatusOK, "{}", pairingtypes.Metadata{Name: "X Node", Value: "1"})},
		// Compression.
		{"gzip accepted, a long reply", "POST /a", "Accept-Encoding: gzip\r\n", call, long},
		{"zstd and gzip accepted, a long reply", "POST /a", "Accept-Encoding: zstd, gzip\r\n", call, long},
		{"gzip accepted, a short reply", "POST /a", "Accept-Encoding: gzip\r\n", call, short},
		{"no coding accepted, a long reply", "POST /a", "", call, long},
		// The WebSocket handshake.
		{"a handshake", "GET /ws", upgrade + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n", "", short},
		{"a handshake from another origin", "GET /ws", upgrade + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nOrigin: https://app.example\r\n", "", short},
		{"a handshake with a key of 13 bytes", "GET /ws", upgrade + "Sec-WebSocket-Key: SGVsbG8sIHdvcmxkIQ==\r\n", "", short},
		{"a handshake without a key", "GET /ws", upgrade, "", short},
		{"a handshake on the root", "GET /", upgrade + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n", "", short},
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	got := map[string]string{}
	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL} {
		var relayed *common.RelayResult
		relay := &recordingRelaySender{send: func(relayCall) (*common.RelayResult, error) {
			if relayed.ClientFacing != nil {
				return relayed, errors.New("all providers failed")
			}
			return relayed, nil
		}}
		addr := serveGoldenListener(t, ctx, apiInterface, relay)
		for _, request := range requests {
			relayed = request.relayed
			relay.reset() // after relayed: its lock is what the relay's read of relayed is ordered by
			headers := "Host: router\r\n" + request.headers
			if request.body != "" && !strings.Contains(headers, "Transfer-Encoding:") {
				headers += fmt.Sprintf("Content-Length: %d\r\n", len(request.body))
			}
			reply := exchangeRaw(t, addr, request.line+" HTTP/1.1\r\n"+headers+"\r\n"+request.body)
			// A request's Trailer line names what the chunked body's trailer holds. No listener hands
			// it on, and fiber v3's never reach the relay.
			calls := strings.ReplaceAll(strings.Join(goldenRelayCalls(relay), " ; "), ",Trailer", "")
			got[apiInterface+" / "+request.name] = reply + "\nrelay " + calls
		}
	}

	goldenPath := filepath.Join("testdata", "listener_wire.golden.json")
	if *updateListenerGolden {
		var encoded bytes.Buffer
		encoder := json.NewEncoder(&encoded)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		require.NoError(t, encoder.Encode(got))
		require.NoError(t, os.WriteFile(goldenPath, encoded.Bytes(), 0o600))
	}
	raw, err := os.ReadFile(goldenPath)
	require.NoError(t, err)
	want := map[string]string{}
	require.NoError(t, json.Unmarshal(raw, &want))
	require.Equal(t, want, got)
}

// exchangeRaw sends request, as it is, on a connection of its own and returns the reply: its head as
// sent, without its Date, and its body. A body in gzip is unpacked, and its length, which is the
// compressor's, is left out of the head.
func exchangeRaw(t *testing.T, addr, request string) string {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = io.WriteString(conn, request)
	require.NoError(t, err)

	reader := bufio.NewReader(conn)
	var head []string
	length, encoded := 0, false
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err, "the reply's head ended after %q", head)
		line = strings.TrimSuffix(line, "\r\n")
		if line == "" {
			break
		}
		name, value, _ := strings.Cut(line, ": ")
		switch name {
		case "Date":
			continue
		case "Content-Length":
			length, err = strconv.Atoi(value)
			require.NoError(t, err)
		case "Content-Encoding":
			require.Equal(t, "gzip", value)
			encoded = true
		}
		head = append(head, line)
	}
	body := make([]byte, length)
	_, err = io.ReadFull(reader, body)
	require.NoError(t, err)
	if encoded {
		unpacked, err := gzip.NewReader(bytes.NewReader(body))
		require.NoError(t, err)
		body, err = io.ReadAll(unpacked)
		require.NoError(t, err)
		head = slices.DeleteFunc(head, func(line string) bool { return strings.HasPrefix(line, "Content-Length: ") })
	}
	if len(body) > 300 {
		body = fmt.Appendf(nil, "%d bytes", len(body))
	}
	return guidPattern.ReplaceAllString(strings.Join(head, "\n")+"\n\n"+string(body), "<GUID>")
}
