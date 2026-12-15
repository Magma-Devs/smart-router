package chainlib

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// A configured provider name written as host:port, which address redaction leaves as it is.
const configuredHostPortName = "rpc.provider-gamma.internal:8545"

// unusablePinRelayError is the error SendRelay returns for a router-select-provider pin the router
// cannot use, built the way GetSessions builds it: the refusal's sentence around the selection's own
// error, whose text lists the providers the router holds for the request.
func unusablePinRelayError(sentence string, sentinel error) error {
	return common.WithRouterSentence(sentence, utils.FormatError(sentence, sentinel,
		utils.LogAttr("selectedProvider", "provider-name-delta"),
		utils.LogAttr("validProviders", append(append([]string(nil), configuredProviderNames...), configuredHostPortName)),
		utils.LogAttr("addon", ""),
		utils.LogAttr("extensions", []string{}),
	))
}

// A pin the router cannot use (a provider that is configured but blocked, a backup, or one that does
// not serve the request; one it cannot send the request to again; a name that matches two providers)
// is answered on every HTTP interface with a sentence of the router's alone: JSON-RPC, Tendermint RPC
// and REST with the router's own PROVIDER_UNAVAILABLE reply, GraphQL with the refusal's sentence in
// its error body, as the gRPC listener answers it. The status stays 500, and the reply holds the
// request's Router-Guid and none of the text the router logs beside the sentence. Masked builds
// answer it the same way.
func TestListeners_APinTheRouterCannotUseIsAnsweredWithItsSentenceAlone(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	jsonRPCBody := `{"jsonrpc":"2.0","id":42,"method":"eth_blockNumber","params":[]}`
	requests := []struct {
		name, apiInterface, method, path, body string
	}{
		{"jsonrpc POST", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", jsonRPCBody},
		{"tendermintrpc POST", spectypes.APIInterfaceTendermintRPC, http.MethodPost, "/", jsonRPCBody},
		{"tendermintrpc GET", spectypes.APIInterfaceTendermintRPC, http.MethodGet, "/status", ""},
		{"rest GET", spectypes.APIInterfaceRest, http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/latest", ""},
		{"rest POST", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/simulate", `{"tx":1}`},
		{"graphql POST", spectypes.APIInterfaceGraphQL, http.MethodPost, "/graphql", `{"query":"{ chainIdentifier }"}`},
	}
	refusals := []struct {
		sentence string
		sentinel error
	}{
		{"Selected provider not available", routersession.SelectedProviderUnavailableError},
		{"Selected provider cannot be retried", routersession.SelectedProviderAlreadyFailedError},
		{"Selected provider name matches more than one provider", routersession.SelectedProviderUnavailableError},
	}
	for _, masked := range []string{"false", "true"} {
		t.Run("masked errors "+masked, func(t *testing.T) {
			original := metrics.ReturnMaskedErrors
			metrics.ReturnMaskedErrors = masked
			t.Cleanup(func() { metrics.ReturnMaskedErrors = original })

			for _, refusal := range refusals {
				t.Run(refusal.sentence, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					relay := &recordingRelaySender{send: answeringWith(nil, unusablePinRelayError(refusal.sentence, refusal.sentinel))}
					addrs := map[string]string{}
					for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL} {
						addrs[apiInterface] = serveGoldenListener(t, ctx, apiInterface, relay)
					}

					for _, req := range requests {
						t.Run(req.name, func(t *testing.T) {
							status, header, respBody := sendToListener(t, ctx, req.method, "http://"+addrs[req.apiInterface]+req.path, req.body)
							text := string(respBody)

							require.Equal(t, http.StatusInternalServerError, status, "%s", text)
							for _, name := range append(append([]string(nil), configuredProviderNames...), configuredHostPortName, "provider-name-delta") {
								require.NotContains(t, text, name, "the reply holds the sentence alone")
							}
							for _, field := range []string{"selectedProvider", "validProviders", "ErrMsg"} {
								require.NotContains(t, text, field, "the reply holds the sentence alone")
							}
							guid := header.Get(common.GUID_HEADER_NAME)
							require.NotEmpty(t, guid, "the reply carries the request's id")
							require.Contains(t, text, guid, "the body's guid is the header's")

							switch req.name {
							case "jsonrpc POST", "tendermintrpc POST", "tendermintrpc GET":
								// The router's own JSON-RPC error object: PROVIDER_UNAVAILABLE and its sentence,
								// under the caller's id (-1 for a Tendermint GET, which has none).
								var reply struct {
									ID    json.RawMessage `json:"id"`
									Error struct {
										Code    int               `json:"code"`
										Message string            `json:"message"`
										Data    map[string]string `json:"data"`
									} `json:"error"`
								}
								require.NoError(t, json.Unmarshal(respBody, &reply), text)
								wantID := "42"
								if req.method == http.MethodGet {
									wantID = "-1"
								}
								require.Equal(t, wantID, string(reply.ID), "the caller's id")
								require.Equal(t, RouterReplyProviderUnavailable.Code, reply.Error.Code)
								require.Equal(t, providerUnavailableSentence, reply.Error.Message)
								require.Equal(t, map[string]string{"guid": guid, "router_error": RouterReplyProviderUnavailable.Name}, reply.Error.Data)
							case "graphql POST":
								var reply struct {
									Error string `json:"error"`
								}
								require.NoError(t, json.Unmarshal(respBody, &reply), text)
								requireSentenceEnvelope(t, reply.Error, guid, refusal.sentence)
							default: // REST: Part I's envelope, whose sentence is the router's own
								var reply struct {
									Error struct {
										Code string `json:"code"`
									} `json:"error"`
								}
								require.NoError(t, json.Unmarshal(respBody, &reply), text)
								require.Equal(t, RouterReplyProviderUnavailable.Name, reply.Error.Code)
							}
						})
					}
				})
			}
		})
	}
}

// providerUnavailableSentence is the sentence of the router's own PROVIDER_UNAVAILABLE reply on
// JSON-RPC, Tendermint RPC and REST.
const providerUnavailableSentence = "The selected provider cannot be asked."

// requireSentenceEnvelope requires envelope, the {"Error_GUID":…,"Error":…} text a GraphQL error
// carries, to hold guid and sentence and nothing else.
func requireSentenceEnvelope(t *testing.T, envelope, guid, sentence string) {
	t.Helper()
	var parsed map[string]string
	require.NoError(t, json.Unmarshal([]byte(envelope), &parsed), envelope)
	require.Equal(t, map[string]string{"Error_GUID": guid, "Error": sentence}, parsed)
}

// sendToListener sends method to url with body, as JSON, and returns the reply's status, headers and
// body.
func sendToListener(t *testing.T, ctx context.Context, method, url, body string) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, url, reader)
	require.NoError(t, err)
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(httpReq)
	require.NoError(t, err)
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	return resp.StatusCode, resp.Header, respBody
}

// The same pin over a JSON-RPC or Tendermint RPC WebSocket: the frame is the router's
// PROVIDER_UNAVAILABLE error under the caller's id, with its sentence alone and the request's guid in
// error.data.
func TestWebSocketFrame_APinTheRouterCannotUseIsAnsweredWithItsSentenceAlone(t *testing.T) {
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	const sentence = "Selected provider not available"
	for name, shape := range map[string]failedRelayShape{"jsonrpc": jsonRPCFailedRelay, "tendermintrpc": tendermintRPCFailedRelay} {
		t.Run(name, func(t *testing.T) {
			cwm := NewConsumerWebsocketManager(ConsumerWebsocketManagerOptions{FailedRelay: shape})
			reply := failedRelayReplyFor(nil, unusablePinRelayError(sentence, routersession.SelectedProviderUnavailableError), "42", []byte(wsFailedRelayRequest), cwm.failedRelay, logger)
			var frame struct {
				ID    json.RawMessage `json:"id"`
				Error struct {
					Message string `json:"message"`
					Data    any    `json:"data"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal(reply.body, &frame), "%s", reply.body)
			require.Equal(t, "7", string(frame.ID), "the caller's id")
			for _, name := range append(append([]string(nil), configuredProviderNames...), configuredHostPortName) {
				require.NotContains(t, string(reply.body), name, "the frame holds the sentence alone")
			}
			require.Equal(t, providerUnavailableSentence, frame.Error.Message)
			require.Contains(t, string(reply.body), `"42"`, "the frame carries the request's guid")
		})
	}
}
