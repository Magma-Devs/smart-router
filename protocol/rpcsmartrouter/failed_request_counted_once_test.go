package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// countOnceAddress is the account the client's eth_getBalance names, which none of the router's own
// checks name, so the upstreams tell the client's attempts from the router's.
const countOnceAddress = "0x4563456345634563456345634563456345634563"

// countOnceUpstreams answer the router's own traffic as an archive ETH1 node and fail every one of
// the client's attempts with a dropped connection. The first attempt any of them receives is held
// for firstHang before the drop, longer than the attempt window, so the router hedges while it is
// still out; every later attempt drops at once, so the router retries.
type countOnceUpstreams struct {
	firstHang time.Duration
	servers   []*httptest.Server

	mu       sync.Mutex
	arrivals []time.Time // the client's attempts, in the order the upstreams received them
}

func newCountOnceUpstreams(t *testing.T, n int, firstHang time.Duration) *countOnceUpstreams {
	t.Helper()
	answers := newFakeUpstreams(t)
	u := &countOnceUpstreams{firstHang: firstHang}
	for range n {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var request struct {
				Method string            `json:"method"`
				Params []json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(raw, &request)
			if request.Method == "eth_getBalance" && len(request.Params) > 0 && strings.Contains(string(request.Params[0]), countOnceAddress) {
				u.mu.Lock()
				u.arrivals = append(u.arrivals, time.Now())
				first := len(u.arrivals) == 1
				u.mu.Unlock()
				if first {
					select {
					case <-time.After(firstHang):
					case <-r.Context().Done():
					}
				}
				dropConnection(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(answers.answer("http", "/node/"+upArchive, raw))
		}))
		t.Cleanup(server.Close)
		u.servers = append(u.servers, server)
	}
	return u
}

func (u *countOnceUpstreams) attempts() []time.Time {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]time.Time(nil), u.arrivals...)
}

// MAG-4563 item 3, through a booted router: one client request that fails after a hedge and a
// retry is one failed request in the counters that count client requests,
// smartrouter_customer_requests_failed_total and smartrouter_errors_total{source="request"}, however
// many attempts it made. The router's own traffic (its tracker polls and probes, answered here)
// runs beside it and adds nothing to them.
//
// smartrouter_requests_failed_total is not one of them: it counts relays, one per failed attempt
// by provider and method (docs/METRICS.md, "These count relays, not client requests"), so it moves
// by the attempts the upstreams received, as smartrouter_errors_total{source="client"} does.
func TestFailedClientRequest_IsCountedOnceWhateverItsRetriesAndHedges_MAG4563(t *testing.T) {
	const (
		window    = 300 * time.Millisecond // router-relay-timeout: the attempt window, the hedge interval
		firstHang = 1200 * time.Millisecond
		customer  = "count-once-mag4563"
		method    = "eth_getBalance"
	)
	providers := []string{"count-once-a", "count-once-b", "count-once-c"}
	upstreams := newCountOnceUpstreams(t, len(providers), firstHang)
	primaries := make([]*routersession.RPCStaticProviderEndpoint, 0, len(providers))
	for i, name := range providers {
		primaries = append(primaries, &routersession.RPCStaticProviderEndpoint{
			Name: name, ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC,
			NodeUrls: []common.NodeUrl{{Url: upstreams.servers[i].URL + "/"}},
		})
	}
	server := bootETH1Endpoint(t, primaries, nil, nil)

	failedAttempts := func() float64 {
		var total float64
		for _, provider := range providers {
			total += gatherCounter(t, "smartrouter_requests_failed_total", map[string]string{"provider_address": provider, "method": method})
		}
		return total
	}
	byCustomer := map[string]string{"spec": "ETH1", "customer": customer, "method": method}
	requestsBefore := gatherCounter(t, "smartrouter_customer_requests_total", byCustomer)
	failedBefore := gatherCounter(t, "smartrouter_customer_requests_failed_total", byCustomer)
	attemptsBefore := failedAttempts()
	hedgesBefore := gatherCounter(t, "smartrouter_hedge_total", map[string]string{"spec": "ETH1", "method": method})
	counted := captureCountedErrors(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	body := `{"jsonrpc":"2.0","id":4563,"method":"eth_getBalance","params":["` + countOnceAddress + `","latest"]}`
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(chainlib.CustomerIDHeader, customer)
	request.Header.Set(common.RELAY_TIMEOUT_HEADER_NAME, window.String())
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	reply, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Contains(t, string(reply), `"error"`, "the request failed: %s", reply)

	// The premise: a hedge and a retry. The first attempt was still out when the window dispatched
	// the second, and the second's failure dispatched the third before the next window.
	attempts := upstreams.attempts()
	require.Len(t, attempts, len(providers), "one attempt per provider")
	require.GreaterOrEqual(t, attempts[1].Sub(attempts[0]), window-50*time.Millisecond, "the second attempt is the window's hedge")
	require.Less(t, attempts[1].Sub(attempts[0]), firstHang, "dispatched while the first was still out")
	require.Equal(t, "2", response.Header.Get(common.RETRY_COUNT_HEADER_NAME), "Router-Retries: every attempt after the first")
	require.Positive(t, gatherCounter(t, "smartrouter_hedge_total", map[string]string{"spec": "ETH1", "method": method})-hedgesBefore, "the request hedged")

	// Every attempt has failed and been counted once the request-level count lands; the wait lets
	// a late count (a second request count, an attempt counted twice) arrive before the reads.
	requestCounts := func() []string {
		var names []string
		for _, c := range counted() {
			if c.source == common.ErrorSourceRequest && c.chainID == "ETH1" {
				names = append(names, c.name)
			}
		}
		return names
	}
	require.Eventually(t, func() bool { return len(requestCounts()) > 0 }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(500 * time.Millisecond)

	require.Equal(t, 1.0, gatherCounter(t, "smartrouter_customer_requests_total", byCustomer)-requestsBefore, "one client request")
	require.Equal(t, 1.0, gatherCounter(t, "smartrouter_customer_requests_failed_total", byCustomer)-failedBefore, "one failed client request")
	require.Equal(t, []string{"PROTOCOL_CONNECTION_CLOSED"}, requestCounts(), `one smartrouter_errors_total{source="request"}`)

	var clientCounts int
	for _, c := range counted() {
		if c.source == common.ErrorSourceClient && c.chainID == "ETH1" {
			clientCounts++
		}
	}
	require.Equal(t, len(attempts), clientCounts, `smartrouter_errors_total{source="client"}: one per failed attempt`)
	require.Equal(t, float64(len(attempts)), failedAttempts()-attemptsBefore, "smartrouter_requests_failed_total: one per failed attempt, by design")
}
