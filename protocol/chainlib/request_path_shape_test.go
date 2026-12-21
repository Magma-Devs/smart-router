package chainlib

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// ambiguousRESTPaths are COSMOSHUB REST paths, as a client sends them, that each hold a segment the
// router does not read as one path (common.AmbiguousRequestPath).
var ambiguousRESTPaths = []string{
	"/cosmos/base/tendermint/v1beta1/blocks/%252e%252e/latest",
	"/cosmos/base/tendermint/v1beta1/blocks/x/..;/latest",
	"/cosmos/base/tendermint/v1beta1/blocks/x/..%252f/latest",
	"/cosmos/base/tendermint/v1beta1/blocks/x/%252e%252e;%25/latest",
	"/cosmos/base/tendermint/v1beta1/blocks/x/..%2500/latest",
	"/cosmos/base/tendermint/v1beta1/blocks/x/..%00/latest",
	"/cosmos/base/tendermint/v1beta1/blocks%5Clatest",
	"/cosmos/base/tendermint/v1beta1/blocks%255Clatest",
	"/cosmos/base/tendermint/v1beta1/blocks/x%5C%25/latest",
	"/cosmos/base/tendermint/v1beta1/blocks\\latest",
}

// MAG-5699: a REST path with a segment the router does not read as one path (common.AmbiguousRequestPath)
// is refused by the parser as a path it cannot read, and the listener answers 400 REQUEST_REFUSED
// before any provider is asked. A plain dot segment is still read, resolved.
func TestRESTParser_APathWithAnAmbiguousSegmentIsRefused(t *testing.T) {
	parser := cosmosHubRESTParser(t, true)
	for _, path := range ambiguousRESTPaths {
		_, err := parser.ParseMsg(path, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
		require.ErrorIs(t, err, ErrRequestPathAmbiguous, path)
		require.ErrorIs(t, err, ErrRESTRequestPathUnreadable, path)
		refusal, ok := restRefusal(err)
		require.True(t, ok, path)
		require.Equal(t, http.StatusBadRequest, refusal.status, path)
		require.Equal(t, RouterReplyRequestRefused, refusal.code, path)
		require.Equal(t, "The request path cannot be read.", refusal.message, path)
	}

	message, err := parser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/x/../latest", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err, "a plain dot segment is resolved, not refused")
	require.Equal(t, latestBlockPath, message.GetApi().GetName())
}

func TestRESTListener_APathWithAnAmbiguousSegmentIs400(t *testing.T) {
	addr, _, calls := serveCosmosHubREST(t, common.ConsumerCmdFlags{})
	for _, path := range ambiguousRESTPaths {
		t.Run(path, func(t *testing.T) {
			resp, body := sendRawHeaders(t, addr, fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", path, addr))
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "body: %s", body)
			message := requireRESTRouterReply(t, body, resp.Header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
			require.Equal(t, "The request path cannot be read.", message)
		})
	}
	require.Empty(t, calls.sent(), "nothing is relayed")

	resp, body := sendRawHeaders(t, addr, fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", latestBlockPath, addr))
	require.Equal(t, http.StatusOK, resp.StatusCode, "body: %s", body)
	require.Len(t, calls.sent(), 1, "a path with no such segment is relayed")
}

// ambiguousTendermintURIPaths are Tendermint RPC GET paths, as the listener hands them over (with no
// leading "/" of the request's own), that each hold a segment the router does not read as one path.
// The ones led by "/" or "//" are requests sent with more than one leading slash: the first segment
// is a segment of the path, not a host.
var ambiguousTendermintURIPaths = []string{
	"%252e%252e/block?height=5",
	"x/..;/block?height=5",
	"x/..%252f/block?height=5",
	"x/%252e%252e;%25/block?height=5",
	"x/..%00/block?height=5",
	"x%5C/block?height=5",
	"x%255C/block?height=5",
	"x\\/block?height=5",
	"/..;/block?height=5",
	"//..;/block?height=5",
	"//%252e%252e/block?height=5",
	"//%255C/block?height=5",
	"//x\\/block?height=5",
}

func newCosmosHubTendermintParser(t *testing.T) ChainParser {
	t.Helper()
	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	return chainParser
}

// MAG-5699: a Tendermint RPC GET is refused on the same rule, 400 REQUEST_REFUSED under id -1.
func TestTendermintURI_APathWithAnAmbiguousSegmentIsRefused(t *testing.T) {
	chainParser := newCosmosHubTendermintParser(t)
	for _, path := range ambiguousTendermintURIPaths {
		_, err := chainParser.ParseMsg(path, nil, "", nil, extensionslib.ExtensionInfo{})
		require.ErrorIs(t, err, ErrRequestPathAmbiguous, path)
		require.ErrorIs(t, err, ErrRESTRequestPathUnreadable, path)
		require.Equal(t, http.StatusBadRequest, JSONRPCFailedRelayStatus(nil, err), path)
	}
	message, err := chainParser.ParseMsg("x/../block?height=5", nil, "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err, "a plain dot segment is resolved, not refused")
	require.Equal(t, "block", message.GetApi().GetName())

	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	relay := &recordingRelaySender{send: parsingWith(chainParser)}
	addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceTendermintRPC, relay)
	for _, path := range ambiguousTendermintURIPaths {
		path = "/" + path
		t.Run(path, func(t *testing.T) {
			resp, body := sendRawHeaders(t, addr, fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", path, addr))
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
			require.Equal(t, "The request path cannot be read.", requireJSONRPCRouterReply(t, resp.Header, body, "-1", RouterReplyRequestRefused))
		})
	}
}

// MAG-5699: a Tendermint RPC GET sent with more than one leading slash is read as a path, the first
// segment included: its dot segments are resolved like any others, and the method the router reads is
// the path the message carries to the sender, under the node url's own path.
func TestTendermintURI_LeadingSlashesLeadAPath(t *testing.T) {
	chainParser := newCosmosHubTendermintParser(t)
	nodeURL := &common.NodeUrl{Url: "https://node.example/tm/KEY"}
	for _, path := range []string{
		"block?height=5",
		"/block?height=5",
		"//block?height=5",
		"//../block?height=5",
		"//./block?height=5",
		"//../../block?height=5",
		"//x/../../block?height=5",
		"//x/..%2F..%2Fblock?height=5",
	} {
		message, err := chainParser.ParseMsg(path, nil, "", nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, path)
		require.Equal(t, "block", message.GetApi().GetName(), path)
		tendermintMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
		require.True(t, ok, path)
		require.Equal(t, "block?height=5", tendermintMessage.Path, path)
		sent, err := nodeURL.RequestURL(tendermintMessage.Path)
		require.NoError(t, err, path)
		require.Equal(t, "https://node.example/tm/KEY/block?height=5", sent, path)
	}

	message, err := chainParser.ParseMsg("x:y/block?height=5", nil, "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, "Default-x:y/block", message.GetApi().GetName(), "a first segment with a colon is path text, not a scheme")
	tendermintMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
	require.True(t, ok)
	sent, err := nodeURL.RequestURL(tendermintMessage.Path)
	require.NoError(t, err)
	require.Equal(t, "https://node.example/tm/KEY/x:y/block?height=5", sent)

	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	var carried []string
	relay := &recordingRelaySender{send: func(call relayCall) (*common.RelayResult, error) {
		message, err := chainParser.ParseMsg(call.url, []byte(call.req), call.connectionType, nil, extensionslib.ExtensionInfo{})
		if err != nil {
			return nil, err
		}
		tendermintMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
		if !ok {
			return nil, errors.New("not a Tendermint RPC message")
		}
		mu.Lock()
		carried = append(carried, message.GetApi().GetName()+" "+tendermintMessage.Path)
		mu.Unlock()
		return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(`{"ok":true}`)}, StatusCode: http.StatusOK}, nil
	}}
	addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceTendermintRPC, relay)
	for _, path := range []string{"///../block?height=5", "///./block?height=5", "///x/../../block?height=5"} {
		resp, body := sendRawHeaders(t, addr, fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", path, addr))
		require.Equal(t, http.StatusOK, resp.StatusCode, "%s: %s", path, body)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"block block?height=5", "block block?height=5", "block block?height=5"}, carried)
}

// MAG-5699: an HTTP reply header holds the bytes of one field value. A value with a control character
// goes with each of those bytes, and each "%", percent-encoded; any other value goes as it is.
func TestSendableHTTPValue(t *testing.T) {
	for value, want := range map[string]string{
		"":                       "",
		"GET /cosmos/bank/x":     "GET /cosmos/bank/x",
		"100%":                   "100%",
		"caf\u00e9":              "caf\u00e9",
		"a\x00b":                 "a%00b",
		"a\rb\nc":                "a%0Db%0Ac",
		"a\tb 50%":               "a%09b 50%25",
		"a\x7fb":                 "a%7Fb",
		"a\x1fb":                 "a%1Fb",
		"\x01\x02":               "%01%02",
		"block\x00?height=5":     "block%00?height=5",
		"tab\there and 7% there": "tab%09here and 7%25 there",
	} {
		require.Equal(t, want, sendableHTTPValue(value), "%q", value)
	}
}

// MAG-5699: the reply headers the HTTP listeners write hold no control character a relay result's
// metadata carried, on the wire: the header block's lines hold none, and the value arrives encoded.
func TestHTTPListenerReplyHeaders_HoldNoControlCharacter(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const value = "GET /x\x00y\rz\nw\tv\x7fu"
	const sent = "GET /x%00y%0Dz%0Aw%09v%7Fu"
	result := &common.RelayResult{
		StatusCode: http.StatusOK,
		Reply: &pairingtypes.RelayReply{Data: []byte(`{"ok":true}`), Metadata: []pairingtypes.Metadata{
			{Name: common.USER_REQUEST_TYPE, Value: value},
		}},
	}
	for _, apiInterface := range []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceTendermintRPC} {
		t.Run(apiInterface, func(t *testing.T) {
			addr := serveGoldenListener(t, ctx, apiInterface, &recordingRelaySender{send: answeringWith(result, nil)})
			head := readRawReplyHead(t, addr, fmt.Sprintf("GET /status HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", addr))
			lines := strings.Split(head, "\r\n")
			found := ""
			for _, line := range lines {
				for i := 0; i < len(line); i++ {
					require.False(t, line[i] < 0x20 || line[i] == 0x7f, "a control byte %#x in the reply header line %q", line[i], line)
				}
				if name, v, ok := strings.Cut(line, ":"); ok && strings.EqualFold(name, common.USER_REQUEST_TYPE) {
					found = strings.TrimSpace(v)
				}
			}
			require.Equal(t, sent, found, "the header arrives with its value encoded")
		})
	}

	app := fiber.New()
	app.Get("/", func(c *fiber.Ctx) error {
		return addHeadersAndSendBytes(c, []pairingtypes.Metadata{{Name: "Router-Plain", Value: "a value 100%"}}, nil)
	})
	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/", nil))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, "a value 100%", resp.Header.Get("Router-Plain"), "a value with no control character goes as it is")
}

// readRawReplyHead writes request to addr over a raw connection and returns the reply's status line
// and header block as the bytes arrived, without the blank line that ends them.
func readRawReplyHead(t *testing.T, addr, request string) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = io.WriteString(conn, request)
	require.NoError(t, err)
	raw, err := io.ReadAll(bufio.NewReader(conn))
	require.NoError(t, err)
	head, _, found := bytes.Cut(raw, []byte("\r\n\r\n"))
	require.True(t, found, "a header block: %q", raw)
	return string(head)
}
