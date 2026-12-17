package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// droppingUpstream answers as an archive ETH1 node until drop is set, then closes the connection
// on every eth_getBalance with no reply. The router's own polls and probes keep their answers, so
// only the client's attempts fail.
type droppingUpstream struct {
	server *httptest.Server
	drop   atomic.Bool
}

func newDroppingUpstream(t *testing.T) *droppingUpstream {
	t.Helper()
	answers := newFakeUpstreams(t)
	d := &droppingUpstream{}
	d.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var request struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(raw, &request)
		if request.Method == "eth_getBalance" && d.drop.Load() {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(answers.answer("http", "/node/"+upArchive, raw))
	}))
	t.Cleanup(d.server.Close)
	return d
}

// A client attempt its upstream never answers is counted in smartrouter_errors_total under a
// PROTOCOL_* transport verdict with source="client", and in smartrouter_requests_failed_total
// for its provider and method. Those are the attempts the removed smartrouter_protocol_errors_total
// was registered for.
func TestUnansweredClientAttemptIsCountedInErrorsTotal(t *testing.T) {
	cases := []struct {
		name    string
		fail    func(*droppingUpstream)
		verdict string
	}{
		{"dropped connection", func(d *droppingUpstream) { d.drop.Store(true) }, "PROTOCOL_CONNECTION_CLOSED"},
		{"refused connection", func(d *droppingUpstream) { d.server.Close() }, "PROTOCOL_CONNECTION_REFUSED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upstream := newDroppingUpstream(t)
			server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
				{Name: "failing", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: upstream.server.URL + "/"}}},
			}, nil, nil)

			counted := captureCountedErrors(t)
			failedBefore := requestsFailed(t, "failing", "eth_getBalance")
			tc.fail(upstream)
			relayGetBalance(t, server)
			require.Eventually(t, func() bool { return requestsFailed(t, "failing", "eth_getBalance") > failedBefore }, 5*time.Second, 10*time.Millisecond,
				"smartrouter_requests_failed_total counts the attempt for its provider and method")

			var verdicts []string
			require.Eventually(t, func() bool {
				verdicts = verdicts[:0]
				for _, c := range counted() {
					if c.source == common.ErrorSourceClient {
						verdicts = append(verdicts, c.name)
					}
				}
				return len(verdicts) > 0
			}, 5*time.Second, 10*time.Millisecond)
			for _, verdict := range verdicts {
				require.Equal(t, tc.verdict, verdict, "every client count of the attempt: %v", verdicts)
			}
		})
	}
}

// requestsFailed reads smartrouter_requests_failed_total for one provider and method off the default
// registry, the one the booted endpoint's manager registers on.
func requestsFailed(t *testing.T, provider, method string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != "smartrouter_requests_failed_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["provider_address"] == provider && labels["method"] == method {
				total += metric.GetCounter().GetValue()
			}
		}
	}
	return total
}
