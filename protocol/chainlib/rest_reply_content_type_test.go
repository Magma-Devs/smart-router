package chainlib

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

const (
	jsonReplyType   = "application/json; charset=utf-8"
	textReplyType   = "text/plain; charset=utf-8"
	binaryReplyType = "application/octet-stream"
)

// The type read off a body that came with no Content-Type: any JSON value is JSON, any other text
// is text, bytes that are not text are a byte stream, and an empty body has no type.
func TestRESTUntypedReplyContentType(t *testing.T) {
	cases := []struct {
		name, body, want string
	}{
		{"a JSON object", `{"network":"arweave.N.1","height":2063190}`, jsonReplyType},
		{"a JSON array", `["a","b"]`, jsonReplyType},
		{"a bare JSON number (a block height)", `2063190`, jsonReplyType},
		{"a bare JSON string (a transaction id)", `"0x5a3e"`, jsonReplyType},
		{"true", `true`, jsonReplyType},
		{"null", `null`, jsonReplyType},
		{"JSON inside whitespace", " \n{\"a\":1}\n", jsonReplyType},
		{"JSON after a byte order mark", "\xef\xbb\xbf{\"a\":1}", jsonReplyType},
		{"a bare hash", `CHzJ_5SdW7eWGArrdOolZNi-NQ6NhQ8USRFHIy0t`, textReplyType},
		{"a status word", `Pending`, textReplyType},
		{"an error sentence", `size_must_be_an_integer`, textReplyType},
		{"JSON cut short", `{"a":`, textReplyType},
		{"an HTML page", `<html><body>Not found</body></html>`, textReplyType},
		{"text outside ASCII", "café", textReplyType},
		{"whitespace only", " \n", textReplyType},
		{"binary", "\x04\x00\x00\x28\xb5\xaa\x4f", binaryReplyType},
		{"binary that starts as JSON", "{\"a\":\"\xff\xfe\"}", binaryReplyType},
		{"empty", ``, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, restUntypedReplyContentType([]byte(tc.body)))
		})
	}
}

// replyOver sends one request of method to a listener of apiInterface served on a socket, whose
// relay answers result and err, and returns the reply's status and its Content-Type header values:
// nil when the reply carries none.
func replyOver(t *testing.T, apiInterface, method string, result *common.RelayResult, err error) (status int, contentType []string, body []byte) {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := serveGoldenListener(t, ctx, apiInterface, &recordingRelaySender{send: answeringWith(result, err)})
	req, reqErr := http.NewRequestWithContext(ctx, method, "http://"+addr+"/cosmos/base/tendermint/v1beta1/blocks/latest", nil)
	require.NoError(t, reqErr)
	resp, doErr := http.DefaultClient.Do(req)
	require.NoError(t, doErr)
	defer resp.Body.Close()
	body, readErr := io.ReadAll(resp.Body)
	require.NoError(t, readErr)
	return resp.StatusCode, resp.Header.Values(fiber.HeaderContentType), body
}

// nodeReply is a node's answer as the relay hands it to the listener when the relay did not fail:
// a 2xx, and a node error (a 4xx) the caller is given as it came.
func nodeReply(status int, body string, headers ...pairingtypes.Metadata) *common.RelayResult {
	return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(body), Metadata: headers}, StatusCode: status}
}

// A REST node's reply that names no Content-Type reaches the client labelled by its body, on the
// reply of a relay that succeeded and on a failed relay's alike (MAG-6399). A client that trusts
// the header reads a bare hash, a status word and an error sentence as text, a binary chunk as
// bytes, and a JSON document as JSON, a failed relay's error document included.
func TestRESTListener_LabelsAnUntypedReplyByItsBody(t *testing.T) {
	const binary = "\x04\x00\x00\x28\xb5\xaa\x4f"
	relayed := []struct {
		name   string
		status int
		body   string
		want   []string
	}{
		{"a JSON object", http.StatusOK, `{"height":2063190}`, []string{jsonReplyType}},
		{"a bare JSON number", http.StatusOK, `2063190`, []string{jsonReplyType}},
		{"a bare hash", http.StatusOK, `CHzJ_5SdW7eWGArrdOolZNi-NQ6NhQ8USRFHIy0t`, []string{textReplyType}},
		{"a 202 status word", http.StatusAccepted, `Pending`, []string{textReplyType}},
		{"a node's 400 sentence", http.StatusBadRequest, `size_must_be_an_integer`, []string{textReplyType}},
		{"a binary chunk", http.StatusOK, binary, []string{binaryReplyType}},
		{"an empty 202", http.StatusAccepted, ``, nil},
	}
	for _, tc := range relayed {
		t.Run("relayed/"+tc.name, func(t *testing.T) {
			status, contentType, body := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet, nodeReply(tc.status, tc.body), nil)
			require.Equal(t, tc.status, status)
			require.Equal(t, tc.body, string(body), "the body goes back as the node sent it")
			require.Equal(t, tc.want, contentType)
		})
	}

	failed := []struct {
		name, body string
		want       []string
	}{
		{"a JSON error document", `{"error":"not_joined"}`, []string{jsonReplyType}},
		{"an error sentence", `node is joining the network`, []string{textReplyType}},
		{"a binary body", binary, []string{binaryReplyType}},
		{"an empty body", ``, nil},
	}
	for _, tc := range failed {
		t.Run("failed/"+tc.name, func(t *testing.T) {
			status, contentType, body := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet,
				upstreamAnswered(http.StatusServiceUnavailable, tc.body, ""), errors.New("the node answered 503"))
			require.Equal(t, http.StatusServiceUnavailable, status)
			require.Equal(t, tc.body, string(body), "the body goes back as the node sent it")
			require.Equal(t, tc.want, contentType)
		})
	}

	// A HEAD is relayed as its GET and answered without the body: it carries the GET's type.
	t.Run("a HEAD carries its GET's type", func(t *testing.T) {
		status, contentType, body := replyOver(t, spectypes.APIInterfaceRest, http.MethodHead, nodeReply(http.StatusOK, `Pending`), nil)
		require.Equal(t, http.StatusOK, status)
		require.Empty(t, body)
		require.Equal(t, []string{textReplyType}, contentType)
	})
}

// A reply that names its Content-Type keeps it, whatever the body, and so does a failed relay's.
// A reply with a Content-Encoding and no Content-Type keeps the listener's application/json: its
// bytes are encoded, so the body is not read.
func TestRESTListener_KeepsATypeTheNodeNames(t *testing.T) {
	t.Run("relayed", func(t *testing.T) {
		for _, name := range []string{"Content-Type", "content-type"} {
			_, contentType, _ := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet,
				nodeReply(http.StatusOK, `a,b`, pairingtypes.Metadata{Name: name, Value: "text/csv"}), nil)
			require.Equal(t, []string{"text/csv"}, contentType, "header name %q", name)
		}
		_, contentType, _ := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet,
			nodeReply(http.StatusOK, `{"a":1}`, pairingtypes.Metadata{Name: "Content-Type", Value: "text/plain"}), nil)
		require.Equal(t, []string{"text/plain"}, contentType, "a JSON body the node calls text stays text")
	})
	t.Run("failed", func(t *testing.T) {
		_, contentType, _ := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet,
			upstreamAnswered(http.StatusServiceUnavailable, `<html></html>`, "text/html"), errors.New("the node answered 503"))
		require.Equal(t, []string{"text/html"}, contentType)
	})
	t.Run("encoded and untyped", func(t *testing.T) {
		for _, coding := range []string{"br", "zstd", "gzip, br", " deflate "} {
			_, contentType, _ := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet,
				nodeReply(http.StatusOK, "\x1b\x03\x00\xf8", pairingtypes.Metadata{Name: "Content-Encoding", Value: coding}), nil)
			require.Equal(t, []string{jsonReplyType}, contentType, "Content-Encoding %q", coding)
		}
	})
}

// A header that says nothing is read as one the node did not send. A Content-Type with no value
// names no type: written to the reply it would put the web framework's text/plain in the label's
// place, on a JSON body too. Content-Encoding: identity, or one with no value, names no encoding:
// the body is as the node wrote it. Each such reply is labelled by its body, on the reply of a relay
// that succeeded and on a failed relay's.
func TestRESTListener_LabelsAReplyWhoseHeadersSayNothing(t *testing.T) {
	header := func(name, value string) pairingtypes.Metadata {
		return pairingtypes.Metadata{Name: name, Value: value}
	}
	relayed := []struct {
		name   string
		header pairingtypes.Metadata
		status int
		body   string
		want   []string
	}{
		{"a valueless type on JSON", header("Content-Type", ""), http.StatusOK, `{"height":2063190}`, []string{jsonReplyType}},
		{"a valueless type on text", header("content-type", ""), http.StatusAccepted, `Pending`, []string{textReplyType}},
		{"a valueless type on binary", header("Content-Type", ""), http.StatusOK, "\x04\x00\x00\x28\xb5\xaa\x4f", []string{binaryReplyType}},
		{"a valueless type on an empty body", header("Content-Type", ""), http.StatusAccepted, ``, nil},
		{"identity on text", header("Content-Encoding", "identity"), http.StatusOK, `Pending`, []string{textReplyType}},
		{"identity, in another case, on JSON", header("content-encoding", " Identity "), http.StatusOK, `2063190`, []string{jsonReplyType}},
		{"a valueless encoding on text", header("Content-Encoding", ""), http.StatusOK, `Pending`, []string{textReplyType}},
	}
	for _, tc := range relayed {
		t.Run("relayed/"+tc.name, func(t *testing.T) {
			status, contentType, body := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet, nodeReply(tc.status, tc.body, tc.header), nil)
			require.Equal(t, tc.status, status)
			require.Equal(t, tc.body, string(body), "the body goes back as the node sent it")
			require.Equal(t, tc.want, contentType)
		})
	}

	failed := []struct {
		name, body string
		want       []string
	}{
		{"a valueless type on a JSON error document", `{"error":"not_joined"}`, []string{jsonReplyType}},
		{"a valueless type on an error sentence", `node is joining the network`, []string{textReplyType}},
		{"a valueless type on an empty body", ``, nil},
	}
	for _, tc := range failed {
		t.Run("failed/"+tc.name, func(t *testing.T) {
			result := upstreamAnswered(http.StatusServiceUnavailable, tc.body, "")
			result.Reply = &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{header("Content-Type", "")}}
			status, contentType, body := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet, result, errors.New("the node answered 503"))
			require.Equal(t, http.StatusServiceUnavailable, status)
			require.Equal(t, tc.body, string(body), "the body goes back as the node sent it")
			require.Equal(t, tc.want, contentType)
		})
	}
}

// A reply that names its Content-Type, or an encoding, is sent without its body being read: the
// reading is paid only by a reply that needs it, and its headers go out as they came. A reply that
// is read goes out without a Content-Type that has no value, and the headers it came with are left
// as they are: a cache entry's are shared.
func TestLabelUntypedReply_ReadsOnlyAnUntypedBody(t *testing.T) {
	node := pairingtypes.Metadata{Name: "X-Node-Header", Value: "node"}
	header := func(name, value string) []pairingtypes.Metadata {
		return []pairingtypes.Metadata{node, {Name: name, Value: value}}
	}
	cases := []struct {
		name        string
		metadata    []pairingtypes.Metadata
		wantRead    bool
		wantHeaders []pairingtypes.Metadata
	}{
		{"untyped", []pairingtypes.Metadata{node}, true, []pairingtypes.Metadata{node}},
		{"no headers", nil, true, nil},
		{"typed", header("Content-Type", "application/json"), false, header("Content-Type", "application/json")},
		{"typed, lower case", header("content-type", "application/json"), false, header("content-type", "application/json")},
		{"a type with no value", header("Content-Type", ""), true, []pairingtypes.Metadata{node}},
		{"a type with no value, lower case", header("content-type", ""), true, []pairingtypes.Metadata{node}},
		{"a type with no value, ahead of another header", []pairingtypes.Metadata{{Name: "Content-Type"}, node}, true, []pairingtypes.Metadata{node}},
		{"encoded", header("content-encoding", "br"), false, header("content-encoding", "br")},
		{"two encodings", header("Content-Encoding", "gzip, br"), false, header("Content-Encoding", "gzip, br")},
		{"identity", header("Content-Encoding", "identity"), true, header("Content-Encoding", "identity")},
		{"identity, upper case", header("Content-Encoding", "IDENTITY"), true, header("Content-Encoding", "IDENTITY")},
		{"an encoding with no value", header("Content-Encoding", ""), true, header("Content-Encoding", "")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			given := slices.Clone(tc.metadata)
			read, decided := false, false
			var headers []pairingtypes.Metadata
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			app.Get("/", func(fiberCtx *fiber.Ctx) error {
				headers, decided = labelUntypedReply(fiberCtx, func([]byte) string {
					read = true
					return textReplyType
				}, tc.metadata, []byte(`Pending`))
				return nil
			})
			resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/", nil))
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, tc.wantRead, read, "the body was read")
			require.Equal(t, tc.wantRead, decided, "the type was decided")
			require.Equal(t, tc.wantHeaders, headers, "the headers to send")
			require.Equal(t, given, tc.metadata, "the reply's own headers are left as they came")
		})
	}
}

// The router's own REST replies stay JSON: a refusal's envelope is the router's body, not a node's.
func TestRESTListener_RouterReplyStaysJSON(t *testing.T) {
	status, contentType, body := replyOver(t, spectypes.APIInterfaceRest, http.MethodGet, nil, common.APINotSupportedError)
	require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
	require.Equal(t, []string{jsonReplyType}, contentType)
}

// JSON-RPC, Tendermint RPC and GraphQL relay JSON bodies only, and keep application/json on a reply
// that names no Content-Type. Only the REST listener reads the type off the body.
func TestHTTPListeners_OtherInterfacesKeepJSONOnAnUntypedReply(t *testing.T) {
	requests := []struct {
		apiInterface, path, body string
	}{
		{spectypes.APIInterfaceJsonRPC, "/", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`},
		{spectypes.APIInterfaceTendermintRPC, "/", `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`},
		{spectypes.APIInterfaceGraphQL, "/graphql", `{"query":"{ chainIdentifier }"}`},
	}
	for _, request := range requests {
		t.Run(request.apiInterface, func(t *testing.T) {
			if !rand.Initialized() {
				rand.InitRandomSeed()
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			addr := serveGoldenListener(t, ctx, request.apiInterface, &recordingRelaySender{send: answeringWith(nodeReply(http.StatusOK, `Pending`), nil)})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+request.path, strings.NewReader(request.body))
			require.NoError(t, err)
			req.Header.Set(fiber.HeaderContentType, "application/json")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode, "body: %s", body)
			require.Equal(t, `Pending`, string(body), "premise: the relay's untyped reply is what the listener sent")
			require.Equal(t, []string{jsonReplyType}, resp.Header.Values(fiber.HeaderContentType))
		})
	}
}
