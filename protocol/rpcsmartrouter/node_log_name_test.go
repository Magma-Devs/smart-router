package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// lockedLines collects the log lines a test captures, from any goroutine.
type lockedLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *lockedLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, string(p))
	return len(p), nil
}

func (l *lockedLines) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// captureLogs writes every log line, trace level included, to the returned collector until the
// test ends.
func captureLogs(t *testing.T) *lockedLines {
	t.Helper()
	captured := &lockedLines{}
	utils.SetGlobalLoggingLevel("trace")
	restore := utils.SetStdLogger(zerolog.New(captured).Level(zerolog.TraceLevel))
	t.Cleanup(func() {
		restore()
		utils.SetGlobalLoggingLevel("debug")
	})
	return captured
}

// requireNoLineHolds fails, naming each one, when a captured line holds any of absent.
func requireNoLineHolds(t *testing.T, lines []string, absent ...string) {
	t.Helper()
	var holding []string
	for _, line := range lines {
		for _, text := range absent {
			if strings.Contains(line, text) {
				holding = append(holding, line)
				break
			}
		}
	}
	require.Empty(t, holding, "log lines that hold the node's address")
}

// requireSomeLineHolds fails when no captured line holds text.
func requireSomeLineHolds(t *testing.T, lines []string, text string) {
	t.Helper()
	for _, line := range lines {
		if strings.Contains(line, text) {
			return
		}
	}
	require.Failf(t, "no log line holds "+text, "%d lines captured", len(lines))
}

// A relay whose upstream fails in transport, logged at trace level, writes no line that holds the
// node's host or IP address: the sender's lines name the node by provider name and url fingerprint,
// and log the error with the node so named.
func TestRelayLogs_NameTheNodeByProviderAndFingerprint(t *testing.T) {
	refused := httptest.NewServer(http.NotFoundHandler())
	refusedURL := refused.URL
	refused.Close()
	for _, tc := range []struct {
		name, url string
		absent    []string
	}{
		{"a DNS failure", "http://" + unnamedUpstreamSecret + ".mainnet.vendor.invalid:8545/", []string{unnamedUpstreamSecret, "vendor.invalid"}},
		// The closed server's own address: the capture is process-wide, and other servers in the
		// package listen on 127.0.0.1 too.
		{"a refused connection", refusedURL, []string{strings.TrimPrefix(refusedURL, "http://")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newRelayEndServerOnURL(t, "node-a", tc.url)
			captured := captureLogs(t)
			_, err := sendRelayEnd(t, server, 9_002, relayEndShortWait, "", relayEndRead)
			require.Error(t, err)
			lines := captured.all()
			require.NotEmpty(t, lines)
			requireNoLineHolds(t, lines, tc.absent...)
			requireSomeLineHolds(t, lines, `"endpoint":"node-a/`+metrics.URLFingerprint(tc.url)+`"`)
		})
	}
}

// A WebSocket subscribe whose dial fails, logged at trace level, writes no line that holds the
// node's host: the manager's and the pool's lines name the node by provider name and fingerprint.
func TestSubscriptionLogs_NameTheNodeByProviderAndFingerprint(t *testing.T) {
	host := unnamedUpstreamSecret + ".mainnet.vendor.invalid"
	nodeURL := "ws://" + host + ":8546/ws"
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), spectypes.APIInterfaceJsonRPC, "ETH1", spectypes.APIInterfaceJsonRPC,
		[]*common.NodeUrl{{Url: nodeURL}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	manager.SetEndpointNames(map[string]string{nodeURL: "node-ws"})
	dial := serveRelayEndSubscriptions(t, newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t)), manager)

	captured := captureLogs(t)
	reply := relayEndExchange(t, dial(), `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)
	require.Contains(t, strings.ToLower(reply), "error")
	lines := captured.all()
	requireNoLineHolds(t, lines, unnamedUpstreamSecret, "vendor.invalid")
	requireSomeLineHolds(t, lines, `"endpoint":"node-ws/`+metrics.URLFingerprint(nodeURL)+`"`)
}

// The boot lines that list each configured provider name its node urls by provider and fingerprint:
// nothing of a url, its host included, reaches them.
func TestConfiguredProviderLines_NameTheNodeByProviderAndFingerprint(t *testing.T) {
	host := unnamedUpstreamSecret + ".mainnet.vendor.invalid"
	urls := []common.NodeUrl{{Url: "https://" + host + "/v2/path"}, {Url: "wss://" + host + "/ws"}}
	provider := &routersession.RPCStaticProviderEndpoint{Name: "node-a", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, Stake: 10, NodeUrls: urls}
	captured := captureLogs(t)
	logConfiguredProvider("Direct RPC Endpoint:", provider, true)
	logConfiguredProvider("Backup Direct RPC Endpoint:", provider, false)
	lines := captured.all()
	requireNoLineHolds(t, lines, unnamedUpstreamSecret, "vendor.invalid")
	endpoints := `"endpoints":"` + metrics.NodeLogName("node-a", urls[0].Url) + "," + metrics.NodeLogName("node-a", urls[1].Url) + `"`
	for _, message := range []string{"Direct RPC Endpoint:", "Backup Direct RPC Endpoint:"} {
		require.True(t, someLineHolds(lines, `"message":"`+message+`"`, endpoints), "no %q line names the urls %s: %v", message, endpoints, lines)
	}
}
