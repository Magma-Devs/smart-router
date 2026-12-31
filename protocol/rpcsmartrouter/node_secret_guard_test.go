package rpcsmartrouter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"golang.org/x/net/dns/dnsmessage"
)

// nodeSecretGuardChild marks the process the guard runs its router in. The guard points the
// process's resolver at a fake DNS server, which only a process of its own may do: every other
// test in the package dials through the same resolver.
const nodeSecretGuardChild = "SMART_ROUTER_NODE_SECRET_GUARD_CHILD"

// TestNodeURLSecretsNeverReachLogsOrSpans boots a router whose node urls carry a secret in a host
// label, in the path and in the query, and runs it through boot, verification, the chain
// trackers, a relay a primary fails in transport, a url verification holds and a refused
// provider. No log line, at trace
// level, and no exported span holds any of the three: a line names a node by provider name and url
// fingerprint (metrics.NodeLogName), and an error by the same name (common.WithNodeAddressAs).
func TestNodeURLSecretsNeverReachLogsOrSpans(t *testing.T) {
	if os.Getenv(nodeSecretGuardChild) == "" {
		// The race leg builds this binary with -race, and the child runs under it too.
		command := exec.Command(os.Args[0], "-test.run=^TestNodeURLSecretsNeverReachLogsOrSpans$", "-test.count=1", "-test.timeout=3m", "-test.v")
		command.Env = append(os.Environ(), nodeSecretGuardChild+"=1")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "the guard's router process failed:\n%s", output)
		require.Contains(t, string(output), "--- PASS: TestNodeURLSecretsNeverReachLogsOrSpans", "the guard's router process ran no test:\n%s", output)
		return
	}

	// Each secret is built here, so no key-shaped value is written in the source.
	hostSecret, pathSecret, querySecret := secretShaped(t), secretShaped(t), secretShaped(t)
	dns := startFakeDNS(t)

	reachable := newFakeUpstreams(t) // the backup, which answers throughout
	failing := newFakeUpstreams(t)   // the primary, closed after boot so its relays fail in transport
	captured := captureLogs(t)
	spans := captureSpans(t)

	nodeURL := func(upstreams *fakeUpstreams, host, personality string) string {
		_, port, err := net.SplitHostPort(strings.TrimPrefix(upstreams.http.URL, "http://"))
		require.NoError(t, err)
		return fmt.Sprintf("http://%s:%s/%s/%s?apikey=%s", host, port, pathSecret, personality, querySecret)
	}
	primaryHost := hostSecret + "-p.vendor.test"
	backupHost := hostSecret + "-b.vendor.test"
	refusedHost := hostSecret + "-y.vendor.test"
	dns.answer(primaryHost, backupHost, refusedHost)
	primaryURL := nodeURL(failing, primaryHost, upArchive)
	backupURL := nodeURL(reachable, backupHost, upArchive)
	// No fake DNS answer: its checks decided nothing, so verification holds the url, a route's last
	// url, and keeps running them in the background (rulebook Q156, MAG-6424).
	unresolvedURL := fmt.Sprintf("http://%s-x.vendor.invalid:1/%s/%s?apikey=%s", hostSecret, pathSecret, upArchive, querySecret)
	// A node on another chain: verification refuses the provider.
	refusedURL := nodeURL(reachable, refusedHost, upWrongChain)

	_, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json",
		[]*routersession.RPCStaticProviderEndpoint{
			{Name: "node-p", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: primaryURL}}},
			{Name: "node-x", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: unresolvedURL}}},
			{Name: "node-y", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: refusedURL}}},
		},
		[]*routersession.RPCStaticProviderEndpoint{
			{Name: "node-b", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: backupURL}}},
		},
		nil)
	// The held url's endpoint is paired too and gets a tracker of its own, so the primary's and the
	// backup's are found by node, not counted: a count of 2 holds only until the third is created.
	trackerCreated := func(lines []string, nodeURL string) bool {
		return someLineHolds(lines, `"message":"created ChainTracker for endpoint"`, `"endpoint":"`+metrics.NodeLogName("", nodeURL)+`"`)
	}
	require.Eventually(t, func() bool {
		lines := captured.all()
		return trackerCreated(lines, primaryURL) && trackerCreated(lines, backupURL)
	}, 20*time.Second, 50*time.Millisecond, "the chain trackers of the primary and the backup were not created")

	// The primary goes away: its relays fail in transport (connection refused), and so do its polls.
	failing.http.CloseClientConnections()
	failing.http.Close()
	_, _, _ = server.endpointChainTrackerManager.PollNow(context.Background(), primaryURL)
	_, _, _ = server.endpointChainTrackerManager.PollNow(context.Background(), backupURL)
	for range 3 {
		relayBlockNumber(t, server)
	}

	lines := captured.all()
	exported := spans.GetSpans()
	secrets := []string{hostSecret, pathSecret, querySecret}
	requireNoLineHolds(t, lines, secrets...)
	for _, span := range exported {
		requireSpanHoldsNone(t, span, secrets...)
	}

	// The checks below read what the router wrote, so the run must reach the paths they guard: boot,
	// a held url's and a refused provider's verification, a chain tracker's failed poll and a relay's
	// failed send.
	reached := []struct{ message, endpoint string }{
		{"created direct RPC connection", metrics.NodeLogName("node-b", backupURL)},
		{"created ChainTracker for endpoint", metrics.NodeLogName("", backupURL)},
		{"holding this node url as a route's last url until a check passes: the check decided nothing", metrics.NodeLogName("node-x", unresolvedURL)},
		{"failed verification on provider startup", metrics.NodeLogName("node-y", refusedURL)},
		{"GET_BLOCKNUM failed sending request", metrics.NodeLogName("", primaryURL)},
		{"direct RPC request failed", metrics.NodeLogName("node-p", primaryURL)},
	}
	for _, line := range reached {
		require.True(t, someLineHolds(lines, `"message":"`+line.message+`"`, `"endpoint":"`+line.endpoint+`"`),
			"no %q line names the node %s", line.message, line.endpoint)
	}
	require.True(t, someSpanRecordsAnError(exported), "no span recorded the primary's transport failure")
}

// secretShaped is a value shaped like a vendor's api key, made at run time.
func secretShaped(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 12)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	return "sk" + hex.EncodeToString(raw)
}

// relayBlockNumber sends one eth_blockNumber through the listener, as a client would.
func relayBlockNumber(t *testing.T, server *RPCSmartRouterServer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
}

// someLineHolds reports whether one line holds every text.
func someLineHolds(lines []string, texts ...string) bool {
	for _, line := range lines {
		holdsAll := true
		for _, text := range texts {
			if !strings.Contains(line, text) {
				holdsAll = false
				break
			}
		}
		if holdsAll {
			return true
		}
	}
	return false
}

// captureSpans exports every span the router starts, sampled always, to the returned exporter until
// the test ends.
func captureSpans(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	previous := otel.GetTracerProvider()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	return exporter
}

func someSpanRecordsAnError(spans tracetest.SpanStubs) bool {
	for _, span := range spans {
		for _, event := range span.Events {
			if event.Name == "exception" {
				return true
			}
		}
	}
	return false
}

// requireSpanHoldsNone fails when the span's name, status, attributes or events hold any of absent.
func requireSpanHoldsNone(t *testing.T, span tracetest.SpanStub, absent ...string) {
	t.Helper()
	texts := []string{span.Name, span.Status.Description}
	for _, attribute := range span.Attributes {
		texts = append(texts, string(attribute.Key)+"="+attribute.Value.String())
	}
	for _, event := range span.Events {
		texts = append(texts, event.Name)
		for _, attribute := range event.Attributes {
			texts = append(texts, string(attribute.Key)+"="+attribute.Value.String())
		}
	}
	for _, text := range texts {
		for _, secret := range absent {
			require.NotContains(t, text, secret, "span %q", span.Name)
		}
	}
}

// fakeDNS answers A queries for the names it is given with 127.0.0.1, and every other name with
// NXDOMAIN. startFakeDNS points the process's resolver at it.
type fakeDNS struct {
	mu    sync.Mutex
	names map[string]bool
}

func (d *fakeDNS) answer(names ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, name := range names {
		d.names[strings.ToLower(name)] = true
	}
}

func (d *fakeDNS) knows(name string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.names[strings.ToLower(strings.TrimSuffix(name, "."))]
}

func startFakeDNS(t *testing.T) *fakeDNS {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	dns := &fakeDNS{names: map[string]bool{}}
	go func() {
		buffer := make([]byte, 1500)
		for {
			n, from, err := conn.ReadFrom(buffer)
			if err != nil {
				return
			}
			if reply, ok := dns.reply(buffer[:n]); ok {
				_, _ = conn.WriteTo(reply, from)
			}
		}
	}()
	address := conn.LocalAddr().String()
	previous := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "udp", address)
		},
	}
	t.Cleanup(func() { net.DefaultResolver = previous })
	return dns
}

func (d *fakeDNS) reply(query []byte) ([]byte, bool) {
	var parser dnsmessage.Parser
	header, err := parser.Start(query)
	if err != nil {
		return nil, false
	}
	question, err := parser.Question()
	if err != nil {
		return nil, false
	}
	known := d.knows(question.Name.String())
	replyHeader := dnsmessage.Header{ID: header.ID, Response: true, Authoritative: true, RecursionDesired: header.RecursionDesired, RecursionAvailable: true}
	if !known {
		replyHeader.RCode = dnsmessage.RCodeNameError
	}
	builder := dnsmessage.NewBuilder(nil, replyHeader)
	if err := builder.StartQuestions(); err != nil {
		return nil, false
	}
	if err := builder.Question(question); err != nil {
		return nil, false
	}
	if err := builder.StartAnswers(); err != nil {
		return nil, false
	}
	if known && question.Type == dnsmessage.TypeA {
		resource := dnsmessage.ResourceHeader{Name: question.Name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: 1}
		if err := builder.AResource(resource, dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}); err != nil {
			return nil, false
		}
	}
	reply, err := builder.Finish()
	return reply, err == nil
}
