package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Two native HTTP upstreams behind the real listener: the provider's identifier must
// stay with its own attempt, while the caller's ID stays with the whole request.
func TestProviderRequestID_NativeHTTPResponseAndRetryLog(t *testing.T) {
	rand.InitRandomSeed()
	// Other package tests exercise info/warn logging. This contract checks the
	// existing debug try lines explicitly, independently of the preceding test.
	utils.SetGlobalLoggingLevel("debug")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") }) // package default
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)
	answer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":"0x10"}`}
	cases := []struct {
		name      string
		first     refusalReply
		peerAsked bool
		provideID bool
	}{
		{"success", answer, false, true},
		{"HTTP200 node error retries", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"missing trie node"}}`}, true, true},
		{"rate limit retries", refusalReply{http.StatusTooManyRequests, `{"statusCode":429,"message":"rate limit"}`}, true, true},
		{"gateway error retries", refusalReply{http.StatusServiceUnavailable, `<html>Unavailable</html>`}, true, true},
		{"truncated JSON retries", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","result":`}, true, true},
		{"no upstream ID is invented", answer, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useRelayEndStore(t, 20, 1<<20)
			utils.EnableDebugLogBuffer(1000)
			t.Cleanup(utils.DisableDebugLogBuffer)
			headers := [2]http.Header{}
			if tc.provideID {
				headers[0] = http.Header{"X-Request-Id": {"first-provider-request"}, "Authorization": {"private-response-token"}, common.ProviderRequestIDHeader: {"forged"}}
				headers[1] = http.Header{"Request-Id": {"peer-provider-request"}}
			}
			hits, server, _ := newRefusalTestServerWithHeaders(t, "ETH1", parser, logs, tc.first, answer, headers)
			address := serveRelayEndJSONRPC(t, server)
			request, err := http.NewRequest(http.MethodPost, "http://"+address+"/", bytes.NewBufferString(refusalTestRequest))
			require.NoError(t, err)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("X-Request-Id", "caller-request")
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Contains(t, string(body), `"result":"0x10"`)
			wantID, wantProvider := "", "refuser"
			if tc.provideID {
				wantID = "first-provider-request"
			}
			if tc.peerAsked {
				wantID, wantProvider = "peer-provider-request", "peer"
			}
			require.Equal(t, wantID, response.Header.Get(common.ProviderRequestIDHeader))
			require.Contains(t, response.Header.Get("Router-Provider-Address"), wantProvider)
			require.Empty(t, response.Header.Get("Authorization"), "unrelated upstream headers stay private")
			require.Empty(t, response.Header.Get("X-Request-Id"), "the upstream ID is not exposed as the caller's header")
			record := requireOneRelayEndRecord(t, response.Header.Get(common.GUID_HEADER_NAME))
			require.Equal(t, "caller-request", record["request_id"])
			require.Equal(t, wantProvider, record["served_by"])
			if wantID == "" {
				require.NotContains(t, record, "upstream_request_id")
			} else {
				require.Equal(t, wantID, record["upstream_request_id"])
			}
			if tc.peerAsked {
				require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
				attempts := record["attempts"].([]any)
				require.Len(t, attempts, 2)
				require.Equal(t, "first-provider-request", attempts[0].(map[string]any)["upstream_request_id"])
				require.Equal(t, "peer-provider-request", attempts[1].(map[string]any)["upstream_request_id"])
			} else {
				require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits))
			}
			tryIDs := map[string]string{}
			for _, raw := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
				var line map[string]any
				decoder := json.NewDecoder(bytes.NewReader(raw))
				decoder.UseNumber() // GUIDs exceed float64's exact integer range.
				require.NoError(t, decoder.Decode(&line))
				if fmt.Sprint(line["GUID"]) != response.Header.Get(common.GUID_HEADER_NAME) {
					continue
				}
				if line["message"] != "direct RPC relay succeeded in goroutine" && line["message"] != "direct RPC relay failed in goroutine" {
					continue
				}
				id, _ := line["upstream_request_id"].(string)
				tryIDs[line["endpoint"].(string)] = id
			}
			wantTryIDs := map[string]string{"refuser": ""}
			if tc.provideID {
				wantTryIDs["refuser"] = "first-provider-request"
			}
			if tc.peerAsked {
				wantTryIDs["peer"] = "peer-provider-request"
			}
			require.Equal(t, wantTryIDs, tryIDs, "each existing try line carries its own native ID")
		})
	}
}

func TestProviderRequestID_NativeGRPCHeadersAndTrailers(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name            string
		answer          *status.Status
		header, trailer metadata.MD
		want            string
	}{
		{"success header", status.New(codes.OK, ""), metadata.Pairs("x-request-id", "grpc-header-id"), nil, "grpc-header-id"},
		{"ambiguous header", status.New(codes.OK, ""), metadata.Pairs("x-request-id", "one", "x-request-id", "two"), metadata.Pairs("request-id", "trailer"), ""},
		{"success trailer", status.New(codes.OK, ""), nil, metadata.Pairs("request-id", "grpc-trailer-id"), "grpc-trailer-id"},
		{"node error uses header first", status.New(codes.InvalidArgument, "invalid request"), metadata.Pairs("x-request-id", "grpc-error-id"), metadata.Pairs("request-id", "trailer-second"), "grpc-error-id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useRelayEndStore(t, 20, 1<<20)
			address := startAnsweringGRPCNode(t, tc.answer, tc.header, tc.trailer)
			header, trailer, err := callRouterOverGRPC(t, address)
			require.Equal(t, tc.answer.Code(), status.Code(err))
			require.Equal(t, tc.answer.Message(), status.Convert(err).Message())
			responseMetadata := header
			if tc.answer.Code() != codes.OK {
				// A trailers-only gRPC status carries response metadata in its trailer block.
				responseMetadata = trailer
			}
			ids := responseMetadata.Get(strings.ToLower(common.ProviderRequestIDHeader))
			if tc.want == "" {
				require.Empty(t, ids)
			} else {
				require.Equal(t, []string{tc.want}, ids)
			}
			require.Empty(t, header.Get("x-request-id"))
			require.Empty(t, trailer.Get("request-id"))
			guid := responseMetadata.Get(strings.ToLower(common.GUID_HEADER_NAME))
			require.Len(t, guid, 1)
			record := requireOneRelayEndRecord(t, guid[0])
			if tc.want == "" {
				require.NotContains(t, record, "upstream_request_id")
			} else {
				require.Equal(t, tc.want, record["upstream_request_id"])
			}
		})
	}
}

func TestProviderRequestID_CacheHitsDoNotReplayOldIDs(t *testing.T) {
	ctx := context.Background()
	parser, message := buildRestProtocolMessage(t, ctx, 100)
	collection := message.GetApiCollection()
	collection.Headers = append(collection.Headers,
		&spectypes.Header{Name: "X-Request-Id", Kind: spectypes.Header_pass_reply},
		&spectypes.Header{Name: "Request-Id", Kind: spectypes.Header_pass_reply})
	old := func() *pairingtypes.RelayReply {
		return &pairingtypes.RelayReply{Data: []byte(`{"block":{}}`), LatestBlock: 100,
			Metadata: []pairingtypes.Metadata{{Name: "Content-Type", Value: "application/json"}, {Name: "X-Request-Id", Value: "old-live-request"}, {Name: common.ProviderRequestIDHeader, Value: "old-normalized"}},
			Trailers: []pairingtypes.Metadata{{Name: "Request-Id", Value: "old-trailer-request"}}}
	}
	server := newSecondaryTestServer(parser, nil, nil, 0)
	reply := old()
	server.filterCachedReplyMetadata(reply, message)
	require.Equal(t, []string{"Content-Type"}, metadataNames(reply.Metadata))
	require.Empty(t, reply.Trailers)
	primary := cachedRelayResult(reply, nil, http.StatusOK, false, (common.CacheLookupReport{}).ServedBy(common.CacheTierPrimary))
	require.Empty(t, primary.UpstreamRequestID)

	fake := &fakeCacheReader{active: true, reply: &pairingtypes.CacheRelayReply{Reply: old(), StatusCode: http.StatusOK}}
	server = newSecondaryTestServer(parser, nil, fake, time.Second)
	served, secondary, _ := runSecondaryLookupWithReport(t, server, message, 100)
	require.True(t, served)
	require.Equal(t, []string{"Content-Type"}, metadataNames(secondary.Reply.Metadata))
	require.Empty(t, secondary.Reply.Trailers)
	require.Empty(t, secondary.UpstreamRequestID)
}

func TestProviderRequestID_AllHTTPAttemptsFail(t *testing.T) {
	rand.InitRandomSeed()
	useRelayEndStore(t, 20, 1<<20)
	parser := ethJsonRPCParser(t)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	first := refusalReply{http.StatusServiceUnavailable, `<html>First gateway unavailable</html>`}
	peer := refusalReply{http.StatusServiceUnavailable, `<html>Peer gateway unavailable</html>`}
	_, server, _ := newRefusalTestServerWithHeaders(t, "ETH1", parser, logs, first, peer,
		[2]http.Header{{"X-Request-Id": {"failed-first-id"}}, {"X-Request-Id": {"failed-peer-id"}}})
	address := serveRelayEndJSONRPC(t, server)
	response, err := http.Post("http://"+address+"/", "application/json", bytes.NewBufferString(refusalTestRequest))
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.GreaterOrEqual(t, response.StatusCode, 400)
	id := response.Header.Get(common.ProviderRequestIDHeader)
	want := map[string]string{first.body: "failed-first-id", peer.body: "failed-peer-id"}[string(body)]
	require.NotEmpty(t, want, "the client receives one upstream's own error body")
	require.Equal(t, want, id, "the ID belongs to the chosen error body, even if another error was logged")
	record := requireOneRelayEndRecord(t, response.Header.Get(common.GUID_HEADER_NAME))
	require.Equal(t, id, record["upstream_request_id"])
	attempts := record["attempts"].([]any)
	require.Len(t, attempts, 2)
	require.Equal(t, "failed-first-id", attempts[0].(map[string]any)["upstream_request_id"])
	require.Equal(t, "failed-peer-id", attempts[1].(map[string]any)["upstream_request_id"])
}

// Exercise every native HTTP sender, including an actual premature body EOF: in
// that case the connection returns no response object, but has received the ID.
func TestProviderRequestID_EveryHTTPInterface(t *testing.T) {
	rand.InitRandomSeed()
	for _, iface := range failedReplyInterfaces() {
		for _, mode := range []string{"answer", "gateway error", "body EOF", "conflicting IDs"} {
			t.Run(iface.name+"/"+mode, func(t *testing.T) {
				useRelayEndStore(t, 20, 1<<20)
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("X-Request-Id", "native-http-attempt")
					w.Header().Set("Content-Type", "application/json")
					if mode == "conflicting IDs" {
						w.Header().Add("X-Request-Id", "different-attempt")
					}
					switch mode {
					case "gateway error":
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, `<html>Unavailable</html>`)
					case "body EOF":
						w.Header().Set("Content-Length", "1000")
						_, _ = io.WriteString(w, `{"unfinished":`)
					default:
						_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":77,"result":{},"data":{}}`)
					}
				}))
				t.Cleanup(upstream.Close)
				got := startFailedReplyRouter(t, iface, upstream.URL)()
				if mode == "body EOF" {
					require.Equal(t, http.StatusBadGateway, got.status)
				}
				record := requireOneRelayEndRecord(t, got.guid)
				if mode == "conflicting IDs" {
					require.Equal(t, http.StatusOK, got.status)
					require.Empty(t, got.header.Get(common.ProviderRequestIDHeader))
					require.NotContains(t, record, "upstream_request_id")
					return
				}
				require.Equal(t, "native-http-attempt", got.header.Get(common.ProviderRequestIDHeader))
				require.Equal(t, "native-http-attempt", record["upstream_request_id"])
				if mode == "answer" {
					require.NotContains(t, record, "attempts", "a single successful attempt keeps the compact event shape")
					return
				}
				attempts := record["attempts"].([]any)
				require.NotEmpty(t, attempts)
				for _, attempt := range attempts {
					require.Equal(t, "native-http-attempt", attempt.(map[string]any)["upstream_request_id"])
				}
			})
		}
	}
}

func TestProviderRequestID_ConsensusAndWriteChooseTheReturnedCopy(t *testing.T) {
	rand.InitRandomSeed()
	iface := failedReplyInterfaces()[0]
	for _, mode := range []string{"consensus", "write"} {
		t.Run(mode, func(t *testing.T) {
			useRelayEndStore(t, 20, 1<<20)
			request := iface
			first, second := relayEndBalance, relayEndBalance
			if mode == "consensus" {
				request.body = relayEndRead
				request.headers = map[string]string{"router-cross-validation-max-participants": "2", "router-cross-validation-agreement-threshold": "2"}
			} else {
				request.body = relayEndWrite
				first, second = relayEndNonceLow, relayEndTxHash
			}
			urls := make([]string, 2)
			for i, body := range []string{first, second} {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if i == 1 {
						time.Sleep(20 * time.Millisecond)
					}
					w.Header().Set("X-Request-Id", []string{"copy-one-id", "copy-two-id"}[i])
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, body)
				}))
				t.Cleanup(upstream.Close)
				urls[i] = upstream.URL
			}
			got := startFailedReplyRouter(t, request, urls...)()
			require.Equal(t, http.StatusOK, got.status)
			record := requireOneRelayEndRecord(t, got.guid)
			ids := map[string]string{"upstream-1": "copy-one-id", "upstream-2": "copy-two-id"}
			want := ids[record["served_by"].(string)]
			require.NotEmpty(t, want)
			require.Equal(t, want, got.header.Get(common.ProviderRequestIDHeader))
			require.Equal(t, want, record["upstream_request_id"])
			attempts := record["attempts"].([]any)
			require.Len(t, attempts, 2)
			for _, value := range attempts {
				attempt := value.(map[string]any)
				require.Equal(t, ids[attempt["upstream"].(string)], attempt["upstream_request_id"])
			}
		})
	}
}
