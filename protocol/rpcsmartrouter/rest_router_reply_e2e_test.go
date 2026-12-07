package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5255 end to end: the REST listener's own replies, through a real listener, the real router and
// httptest upstreams (the MAG-4481 harness, failed_relay_reply_e2e_test.go).

// methodRecordingUpstream answers every request with 200 and body, and records the method of each.
type methodRecordingUpstream struct {
	url     string
	mu      sync.Mutex
	methods []string
}

func newMethodRecordingUpstream(t *testing.T, body string) *methodRecordingUpstream {
	t.Helper()
	upstream := &methodRecordingUpstream{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstream.mu.Lock()
		upstream.methods = append(upstream.methods, r.Method)
		upstream.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	upstream.url = server.URL
	return upstream
}

func (u *methodRecordingUpstream) received() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.methods...)
}

// restFailedReplyInterface is the MAG-4481 harness's REST lane.
func restFailedReplyInterface(t *testing.T) failedReplyInterface {
	t.Helper()
	iface := failedReplyInterfaces()[1]
	require.Equal(t, "rest", iface.name)
	return iface
}

// restRouterError reads the router error and the sentence of the router's own REST reply, and checks
// that its guid is the Router-Guid header.
func restRouterError(t *testing.T, read failedReplyClientRead) (routerError, message string) {
	t.Helper()
	var envelope struct {
		Error struct {
			Code    string            `json:"code"`
			Message string            `json:"message"`
			Data    map[string]string `json:"data"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(read.body), &envelope), read.body)
	require.Equal(t, envelope.Error.Code, envelope.Error.Data["router_error"], read.body)
	require.NotEmpty(t, read.guid)
	require.Equal(t, read.guid, envelope.Error.Data["guid"], "Router-Guid equals error.data.guid")
	return envelope.Error.Code, envelope.Error.Message
}

func TestRESTRouterReply_EndToEnd_MAG5255(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 2 * time.Second
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	// MAG-3525: a HEAD of a path the spec serves with GET is relayed as that GET, once, and answered
	// with the GET's status and headers and no body.
	t.Run("a HEAD is served as its GET", func(t *testing.T) {
		iface := restFailedReplyInterface(t)
		iface.method = http.MethodHead
		upstream := newMethodRecordingUpstream(t, `{"block":{"header":{"height":"17"}}}`)
		read := startFailedReplyRouter(t, iface, upstream.url)()
		require.Equal(t, http.StatusOK, read.status)
		require.Empty(t, read.body, "a HEAD reply has no body")
		require.Equal(t, []string{http.MethodGet}, upstream.received(), "exactly one upstream call, and it is a GET")
		require.Equal(t, "upstream-1", read.header.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "the GET's headers")
	})

	// The request's router-providers-block names every provider: the caller's own doing, so a 400, not
	// the 503 of a router with no provider. Blocking one of two leaves the other to serve it.
	t.Run("a router-providers-block that excludes every provider is refused", func(t *testing.T) {
		iface := restFailedReplyInterface(t)
		first, second := newMethodRecordingUpstream(t, `{}`), newMethodRecordingUpstream(t, `{}`)
		iface.headers = map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1,upstream-2"}
		read := startFailedReplyRouter(t, iface, first.url, second.url)()
		require.Equal(t, http.StatusBadRequest, read.status, read.body)
		routerError, message := restRouterError(t, read)
		require.Equal(t, chainlib.RouterReplyRequestRefused.Name, routerError)
		require.Equal(t, "The request's router-providers-block excludes every provider that could serve this request.", message)
		require.Empty(t, append(first.received(), second.received()...), "no provider is asked")

		iface.headers = map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1"}
		read = startFailedReplyRouter(t, iface, first.url, second.url)()
		require.Equal(t, http.StatusOK, read.status, read.body)
		require.Equal(t, "upstream-2", read.header.Get(common.PROVIDER_ADDRESS_HEADER_NAME))
	})

	// A pin on a provider the same request blocks: the pinned provider cannot be asked.
	t.Run("a pin on a provider the request blocks is PROVIDER_UNAVAILABLE", func(t *testing.T) {
		iface := restFailedReplyInterface(t)
		upstream := newMethodRecordingUpstream(t, `{}`)
		iface.headers = map[string]string{
			common.SELECT_PROVIDER_HEADER_NAME:           "upstream-1",
			common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1",
		}
		read := startFailedReplyRouter(t, iface, upstream.url)()
		require.Equal(t, http.StatusInternalServerError, read.status, read.body)
		routerError, message := restRouterError(t, read)
		require.Equal(t, chainlib.RouterReplyProviderUnavailable.Name, routerError)
		require.Equal(t, "The selected provider cannot be asked.", message)
		require.Empty(t, upstream.received())
	})

	// One of the two cross-validation headers without the other is the caller's mistake.
	t.Run("one cross-validation header without the other is refused", func(t *testing.T) {
		iface := restFailedReplyInterface(t)
		upstream := newMethodRecordingUpstream(t, `{}`)
		iface.headers = map[string]string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "2"}
		read := startFailedReplyRouter(t, iface, upstream.url)()
		require.Equal(t, http.StatusBadRequest, read.status, read.body)
		routerError, _ := restRouterError(t, read)
		require.Equal(t, chainlib.RouterReplyRequestRefused.Name, routerError)
		require.Empty(t, upstream.received())
	})

	// Cross-validation whose providers answer differently: main has no router error of its own for
	// it, so the reply keeps the relay's 500 and names NO_PROVIDER_ANSWER with its own sentence.
	t.Run("cross-validation whose providers disagree", func(t *testing.T) {
		iface := restFailedReplyInterface(t)
		first := newMethodRecordingUpstream(t, `{"block":{"header":{"height":"17"}}}`)
		second := newMethodRecordingUpstream(t, `{"block":{"header":{"height":"18"}}}`)
		iface.headers = map[string]string{
			common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "2",
			common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
		}
		read := startFailedReplyRouter(t, iface, first.url, second.url)()
		require.Equal(t, http.StatusInternalServerError, read.status, read.body)
		require.Equal(t, common.CrossValidationReasonNoAgreement, read.header.Get(common.CROSS_VALIDATION_FAILURE_REASON_HEADER), "setup: the providers disagreed")
		routerError, message := restRouterError(t, read)
		require.Equal(t, chainlib.RouterReplyNoProviderAnswer.Name, routerError)
		require.Equal(t, "The providers did not agree on an answer.", message)
	})
}

// A REST HEAD is relayed as the GET it reads (MAG-3525): the relay carries GET, so it has the GET's
// cache key, and the node is sent the GET.
func TestParseRelay_ARESTHeadIsRelayedAsItsGet(t *testing.T) {
	parser := restFailedReplyInterface(t).parser(t)
	rpcss := &RPCSmartRouterServer{
		chainParser:    parser,
		listenEndpoint: &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest},
	}
	const path = "/cosmos/base/tendermint/v1beta1/blocks/latest"
	head, err := rpcss.ParseRelay(context.Background(), path, "", http.MethodHead, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	get, err := rpcss.ParseRelay(context.Background(), path, "", http.MethodGet, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)

	require.Equal(t, http.MethodGet, head.RelayPrivateData().ConnectionType, "the relay is the GET")
	require.Equal(t, http.MethodGet, head.GetApiCollection().CollectionData.Type, "the node is sent the GET")
	headKey, _, err := head.HashCacheRequest("COSMOSHUB")
	require.NoError(t, err)
	getKey, _, err := get.HashCacheRequest("COSMOSHUB")
	require.NoError(t, err)
	require.True(t, bytes.Equal(headKey, getKey), "a HEAD reads and writes the GET's cache entry")
}

// A spec with a HEAD collection of its own serves a HEAD on it: the node is sent the HEAD, and the
// relay carries HEAD, so it never shares the GET's cache entry, which holds a body.
func TestParseRelay_ARESTHeadOnTheSpecsOwnHEADCollectionStaysAHead(t *testing.T) {
	f := newRESTWireFixture(t)
	f.addCollection(http.MethodHead, latestBlockApiName)
	rpcss := &RPCSmartRouterServer{
		chainParser:    f.parser,
		listenEndpoint: &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest},
	}
	head, err := rpcss.ParseRelay(context.Background(), latestBlockApiName, "", http.MethodHead, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	require.Equal(t, http.MethodHead, head.GetApiCollection().CollectionData.Type)
	require.Equal(t, http.MethodHead, head.RelayPrivateData().ConnectionType)
}

// relayEndOf is the relay_end event the router logged for the request whose guid is guid, nil when
// none was logged since the debug log buffer was enabled.
func relayEndOf(guid string) map[string]any {
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 100000) {
		record := map[string]any{}
		if json.Unmarshal(line, &record) != nil {
			continue
		}
		if record["event"] == relayEndEvent && record["GUID"] == guid {
			return record
		}
	}
	return nil
}

// MAG-5255: REST answers a router-providers-block that names every provider with 400 REQUEST_REFUSED,
// and its relay_end names the caller's error. The other interfaces answer it as before, word for word:
// the mark the session manager puts on the empty pool keeps the error's text, which their replies
// carry.
func TestRESTRouterReply_ABlockOfEveryProviderChangesOnlyREST(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 2 * time.Second
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })
	utils.EnableDebugLogBuffer(100000)
	t.Cleanup(utils.DisableDebugLogBuffer)

	for _, iface := range failedReplyInterfaces() {
		t.Run(iface.name, func(t *testing.T) {
			upstream := newMethodRecordingUpstream(t, `{}`)
			iface.headers = map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1"}
			read := startFailedReplyRouter(t, iface, upstream.url)()
			require.Empty(t, upstream.received(), "no provider is asked")
			relayEnd := relayEndOf(read.guid)
			require.NotNil(t, relayEnd, "the request's relay_end")
			if iface.restShape {
				require.Equal(t, http.StatusBadRequest, read.status, read.body)
				routerError, _ := restRouterError(t, read)
				require.Equal(t, chainlib.RouterReplyRequestRefused.Name, routerError)
				require.Equal(t, common.RouterErrorUserInvalidRequest.Name, relayEnd["error_code"], "relay_end names the caller's error, as the reply does")
				return
			}
			require.Equal(t, http.StatusInternalServerError, read.status, read.body)
			require.Contains(t, read.body, routersession.PairingListEmptyError.Error(), "the reply reads as before")
			for _, added := range []string{"router-providers-block", "excludes every provider", routersession.ProvidersBlockedByCallerError.Error()} {
				require.NotContains(t, read.body, added)
			}
			require.Equal(t, common.RouterErrorNoProviders.Name, relayEnd["error_code"], "relay_end as before")
		})
	}
}
