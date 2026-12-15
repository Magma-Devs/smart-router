package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// The golden files in testdata/relay_end are the event as docs/RELAY-END-EVENT.md describes it,
// one per exit path. Regenerate with: go test ./protocol/rpcsmartrouter/ -run RelayEnd -update-relay-end
var updateRelayEndGolden = flag.Bool("update-relay-end", false, "rewrite testdata/relay_end from the captured events")

// captureRelayEnds turns on the in-memory log sink, which LogEvent writes to like the
// others, and returns a reader for the relay_end lines written since.
func captureRelayEnds(t *testing.T) func() []string {
	t.Helper()
	utils.EnableDebugLogBuffer(200000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	return func() []string {
		var lines []string
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
			if strings.Contains(string(record), `"event":"relay_end"`) {
				lines = append(lines, strings.TrimSpace(string(record)))
			}
		}
		return lines
	}
}

// retiredLines are the narrative lines relay_end replaces: a reader that counts both shapes would
// count a request that wrote one of them twice.
var retiredLines = []string{
	"relay finished",
	"failed getting responses from RPC endpoints",
	"failed processing responses from RPC endpoints",
	"write outcome unknown",
}

// requireNoRetiredLine fails when a line written for guid is one relay_end replaces.
func requireNoRetiredLine(t *testing.T, guid uint64) {
	t.Helper()
	mine := `"GUID":"` + strconv.FormatUint(guid, 10) + `"`
	for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
		if line := string(record); strings.Contains(line, mine) {
			for _, retired := range retiredLines {
				require.NotContains(t, line, `"message":"`+retired+`"`, "relay_end replaces this line")
			}
		}
	}
}

// onlyRelayEnd returns the one relay_end written for guid, failing on none or several.
func onlyRelayEnd(t *testing.T, lines []string, guid uint64) string {
	t.Helper()
	var mine []string
	for _, line := range lines {
		if strings.Contains(line, `"GUID":"`+strconv.FormatUint(guid, 10)+`"`) {
			mine = append(mine, line)
		}
	}
	require.Len(t, mine, 1, "exactly one relay_end per relay")
	t.Logf("relay_end: %s", mine[0])
	return mine[0]
}

var relayEndPort = regexp.MustCompile(`127\.0\.0\.1:\d+`)

// normalizeRelayEnd drops what differs between runs: the timestamp, latencies and loopback ports.
// Attempts of one batch go out in arbitrary order, so a case that fans out sorts them.
func normalizeRelayEnd(t *testing.T, line string, sortAttempts bool) map[string]any {
	t.Helper()
	var event map[string]any
	require.NoError(t, json.Unmarshal([]byte(line), &event), line)
	delete(event, "time")
	requireRelayEndNumber(t, event, "latency_ms")
	event["latency_ms"] = "<ms>"
	// Error texts quote the loopback port and, in their attribute dump, the GUID.
	guid := requireRelayEndString(t, event, "GUID")
	stable := func(text string) string {
		text = relayEndPort.ReplaceAllString(text, "127.0.0.1:<port>")
		if guid != "" {
			text = strings.ReplaceAll(text, guid, "<GUID>")
		}
		return text
	}
	event["error"] = stable(requireRelayEndString(t, event, "error"))
	if customer, ok := event["customer_request"].(map[string]any); ok {
		require.Equal(t, event["GUID"], customer["GUID"])
		require.Equal(t, true, customer["terminal"])
		require.Equal(t, "customer", customer["request_kind"])
		require.GreaterOrEqual(t, customer["completed_at_ns"], customer["started_at_ns"])
		customer["GUID"] = "<customer request>"
		customer["started_at_ns"], customer["completed_at_ns"], customer["duration_ms"] = "<ns>", "<ns>", "<ms>"
		if diagnostic, ok := customer["error_message"].(string); ok {
			customer["error_message"] = stable(diagnostic)
		}
	}

	// The upstreams one batch's consistency check passes over are listed in arbitrary order.
	if skipped, isList := event["skipped"].([]any); isList {
		upstream := func(i int) string {
			skip, _ := skipped[i].(map[string]any)
			return fmt.Sprint(skip["upstream"])
		}
		sort.SliceStable(skipped, func(i, j int) bool { return upstream(i) < upstream(j) })
	}

	raw, present := event["attempts"]
	if !present {
		return event
	}
	list, isList := raw.([]any)
	require.True(t, isList, "attempts is an array")
	attempts := make([]map[string]any, 0, len(list))
	for _, item := range list {
		attempt, isObject := item.(map[string]any)
		require.True(t, isObject, "an attempt is an object")
		for _, timing := range []string{"latency_ms", "sent_ms"} {
			if _, known := attempt[timing]; known {
				requireRelayEndNumber(t, attempt, timing)
				attempt[timing] = "<ms>"
			}
		}
		attempt["message"] = stable(requireRelayEndString(t, attempt, "message"))
		attempts = append(attempts, attempt)
	}
	if sortAttempts {
		sort.SliceStable(attempts, func(i, j int) bool {
			return fmt.Sprint(attempts[i]["upstream"]) < fmt.Sprint(attempts[j]["upstream"])
		})
	}
	event["attempts"] = attempts
	return event
}

func requireRelayEndString(t *testing.T, object map[string]any, key string) string {
	t.Helper()
	value, isString := object[key].(string)
	require.True(t, isString, "%s is a string", key)
	return value
}

func requireRelayEndNumber(t *testing.T, object map[string]any, key string) {
	t.Helper()
	_, isNumber := object[key].(float64)
	require.True(t, isNumber, "%s is a number", key)
}

func requireRelayEndGolden(t *testing.T, name string, event map[string]any) {
	t.Helper()
	var got bytes.Buffer
	encoder := json.NewEncoder(&got)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	require.NoError(t, encoder.Encode(event))
	path := filepath.Join("testdata", "relay_end", name+".json")
	if *updateRelayEndGolden {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, got.Bytes(), 0o644))
		return
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "golden file missing: run with -update-relay-end")
	require.JSONEq(t, string(want), got.String())
}

// relayEndNode is one upstream. A nil handler is an address that refuses connections.
type relayEndNode struct {
	name    string
	handler http.HandlerFunc
}

func relayEndReply(status int, body string, delay time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

// relayEndSilent takes the request and never answers. The body is drained so the server notices
// when the router gives up on the attempt and hangs up.
func relayEndSilent(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	<-r.Context().Done()
}

// newRelayEndServer is a real router over real upstreams, every one a primary.
func newRelayEndServer(t *testing.T, chainID, apiInterface string, chainParser chainlib.ChainParser, nodes ...relayEndNode) *RPCSmartRouterServer {
	t.Helper()
	server, _ := newRelayEndServerWithBackups(t, chainID, apiInterface, chainParser, nodes, nil)
	return server
}

// newRelayEndServerWithBackups adds a backup tier, which the router turns to only when no primary
// is left. It also returns each upstream's URL by name.
func newRelayEndServerWithBackups(t *testing.T, chainID, apiInterface string, chainParser chainlib.ChainParser, primaries, backups []relayEndNode) (*RPCSmartRouterServer, map[string]string) {
	t.Helper()
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID)
	return newRelayEndServerScoredBy(t, optimizer, chainID, apiInterface, chainParser, primaries, backups)
}

// newRelayEndServerScoredBy is newRelayEndServerWithBackups whose session manager reports to
// optimizer, so a test can watch what each relay is scored as (scoringSpyOptimizer).
func newRelayEndServerScoredBy(t *testing.T, optimizer routersession.ProviderOptimizer, chainID, apiInterface string, chainParser chainlib.ChainParser, primaries, backups []relayEndNode) (*RPCSmartRouterServer, map[string]string) {
	t.Helper()
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	urls := map[string]string{}
	tier := func(nodes []relayEndNode) map[uint64]*routersession.ConsumerSessionsWithProvider {
		providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
		for i, node := range nodes {
			providers[uint64(i)], urls[node.name] = relayEndProvider(t, node)
		}
		return providers
	}
	if len(primaries) > 0 || len(backups) > 0 {
		require.NoError(t, csm.UpdateAllProviders(1, tier(primaries), tier(backups)))
	}
	// As the router does at boot: every configured name, so a pin can be told apart from a name
	// the router does not have (MAG-3800).
	configured := []string{}
	for _, node := range append(append([]relayEndNode{}, primaries...), backups...) {
		configured = append(configured, node.name)
	}
	csm.SetConfiguredProviderNames(configured)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}, urls
}

// relayEndProvider serves node on a local address, or reserves one that refuses connections, and
// returns the provider with its URL.
func relayEndProvider(t *testing.T, node relayEndNode) (*routersession.ConsumerSessionsWithProvider, string) {
	t.Helper()
	var url string
	if node.handler == nil {
		refused := httptest.NewServer(http.NotFoundHandler())
		url = refused.URL
		refused.Close()
	} else {
		upstream := httptest.NewServer(node.handler)
		t.Cleanup(upstream.Close)
		// Runs first: a write's attempt outlives its request, and Close waits for its handler.
		t.Cleanup(upstream.CloseClientConnections)
		url = upstream.URL
	}
	connection, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: url}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider(node.name, []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	return provider, url
}

// relayEndNoCustomerID is the customer id a listener passes for a request without a customer-id header.
const relayEndNoCustomerID = metrics.CustomerNone

// sendRelayEnd sends body the way every HTTP listener does: SendRelay, with the GUID the
// listener minted on the context, for a request without a customer-id header.
func sendRelayEnd(t *testing.T, server *RPCSmartRouterServer, guid uint64, timeout time.Duration, url, body string, metadata ...pairingtypes.Metadata) (*common.RelayResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), timeout)
	defer cancel()
	return server.SendRelay(ctx, url, body, http.MethodPost, relayEndNoCustomerID, "", nil, metadata)
}

const (
	relayEndRead      = `{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"],"id":1}`
	relayEndWrite     = `{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x02f8b00184773594008504a817c80083030d4094a0b86991c6218b36c1d19d4a2e9eb0ce3606eb4880b844a9059cbb"],"id":1}`
	relayEndBalance   = `{"jsonrpc":"2.0","id":1,"result":"0x10"}`
	relayEndTxHash    = `{"jsonrpc":"2.0","id":1,"result":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"}`
	relayEndReverted  = `{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted"}}`
	relayEndNonceLow  = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"nonce too low: next nonce 7, tx nonce 6"}}`
	relayEndNodeDown  = `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"node is down"}}`
	relayEndThrottled = `{"jsonrpc":"2.0","id":1,"error":{"code":429,"message":"Too many requests"}}`
	relayEndShortWait = 5 * time.Second
)

// relayEndCrossValidate asks for a cross-validated relay of maxParticipants providers, agreementThreshold
// of which have to agree.
func relayEndCrossValidate(maxParticipants, agreementThreshold int) []pairingtypes.Metadata {
	return []pairingtypes.Metadata{
		{Name: common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, Value: strconv.Itoa(maxParticipants)},
		{Name: common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, Value: strconv.Itoa(agreementThreshold)},
	}
}

// relayEndThreeBalances is three upstreams that would each answer the same balance at once.
func relayEndThreeBalances(*testing.T) []relayEndNode {
	return []relayEndNode{
		{"node-a", relayEndReply(200, relayEndBalance, 0)},
		{"node-b", relayEndReply(200, relayEndBalance, 0)},
		{"node-c", relayEndReply(200, relayEndBalance, 0)},
	}
}

// relayEndSeedTips sets the chain tip and, by upstream name, the tip each upstream's own URL is at.
func relayEndSeedTips(chainTip int64, tips map[string]int64) func(*testing.T, *RPCSmartRouterServer, *provideroptimizer.ProviderOptimizer, map[string]string) {
	return func(_ *testing.T, server *RPCSmartRouterServer, _ *provideroptimizer.ProviderOptimizer, urls map[string]string) {
		server.chainState = seedChainTip(chainTip)
		for name, url := range urls {
			seedEndpointTip("ETH1", spectypes.APIInterfaceJsonRPC, url, tips[name])
		}
	}
}

// relayEndRefusedUnsent checks a cross-validated request refused for capacity.
func relayEndRefusedUnsent(t *testing.T, result *common.RelayResult, err error) {
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, common.CrossValidationReasonInsufficientCapacity, result.CrossValidationFailureReason)
}

// relayEndCaseGUID is stable per case name, so adding a case leaves the other golden files alone.
func relayEndCaseGUID(name string) uint64 {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(name))
	return 7_000_000 + uint64(hash.Sum32()%1_000_000)
}

func TestRelayEnd_ExitPaths(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)

	cases := []struct {
		name string
		// fanOut marks a stateful relay, whose single batch goes out in arbitrary order.
		fanOut   bool
		nodes    func(t *testing.T) []relayEndNode
		backups  func(t *testing.T) []relayEndNode
		url      string
		body     string
		metadata []pairingtypes.Metadata
		timeout  time.Duration
		// seed sets what the router knows before the request: the chain tip, each upstream's own tip
		// by its URL, and the block the optimizer last saw an upstream at.
		seed  func(t *testing.T, server *RPCSmartRouterServer, optimizer *provideroptimizer.ProviderOptimizer, urls map[string]string)
		check func(t *testing.T, result *common.RelayResult, err error)
	}{
		{
			name: "read_ok",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}
			},
			body:  relayEndRead,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.NoError(t, err) },
		},
		{
			name: "read_node_error",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndReverted, 0)}}
			},
			body: relayEndRead,
			check: func(t *testing.T, result *common.RelayResult, err error) {
				require.NoError(t, err, "a node error is the node's answer")
				require.Contains(t, string(result.Reply.Data), "execution reverted")
			},
		},
		{
			name:   "write_node_error",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{
					{"node-a", relayEndReply(200, relayEndNonceLow, 0)},
					{"node-b", relayEndReply(200, relayEndNonceLow, 300*time.Millisecond)},
				}
			},
			body:  relayEndWrite,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.NoError(t, err) },
		},
		{
			name:   "write_accepted_after_a_rejection",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{
					{"node-a", relayEndReply(200, relayEndNonceLow, 0)},
					{"node-b", relayEndReply(200, relayEndTxHash, 300*time.Millisecond)},
				}
			},
			body: relayEndWrite,
			check: func(t *testing.T, result *common.RelayResult, err error) {
				require.NoError(t, err)
				require.Contains(t, string(result.Reply.Data), "0x5c504ed4")
			},
		},
		{
			// node-a answered and node-b never did, so the reason is a node still silent, not that
			// nobody responded (MAG-4380).
			name:   "write_unknown",
			fanOut: true,
			nodes: func(t *testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndNonceLow, 0)}, {"node-b", relayEndSilent}}
			},
			body:    relayEndWrite,
			timeout: 1500 * time.Millisecond,
			check: func(t *testing.T, _ *common.RelayResult, err error) {
				require.ErrorIs(t, err, errUnclearWriteNodeSilent)
			},
		},
		{
			// Nothing comes back at all: the router answers for itself, with its OUTCOME_UNKNOWN reply
			// and HTTP 200 (MAG-5232). That reply carries the request's headers, as a write some
			// upstream answered does (MAG-3980): the GUID, and every upstream the write went to.
			name:   "write_unknown_every_upstream_silent",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndSilent}, {"node-b", relayEndSilent}}
			},
			body:    relayEndWrite,
			timeout: 1500 * time.Millisecond,
			check: func(t *testing.T, result *common.RelayResult, err error) {
				require.ErrorIs(t, err, errUnknownWriteOutcome)
				require.NotNil(t, result, "the reply carries no headers")
				require.Equal(t, http.StatusOK, result.StatusCode)
				outcome, _ := replyHeader(result.GetReply().GetMetadata(), common.WRITE_OUTCOME_HEADER_NAME)
				require.Equal(t, writeOutcomeUnknown, outcome)
				guid, _ := replyHeader(result.GetReply().GetMetadata(), common.GUID_HEADER_NAME)
				require.Equal(t, strconv.FormatUint(relayEndCaseGUID("write_unknown_every_upstream_silent"), 10), guid)
				providers, _ := replyHeader(result.GetReply().GetMetadata(), common.PROVIDER_ADDRESS_HEADER_NAME)
				require.ElementsMatch(t, []string{"node-a", "node-b"}, strings.Split(providers, ","))
			},
		},
		{
			// The only primary refuses the connection, so the read is retried on the backup, which
			// answers. The client gets an ok; the attempts show the failure it recovered from.
			name:  "read_recovered",
			nodes: func(*testing.T) []relayEndNode { return []relayEndNode{{"node-a", nil}} },
			backups: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-b", relayEndReply(200, relayEndBalance, 0)}}
			},
			body:  relayEndRead,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.NoError(t, err) },
		},
		{
			name:  "no_answer",
			nodes: func(*testing.T) []relayEndNode { return []relayEndNode{{"node-a", nil}} },
			body:  relayEndRead,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.Error(t, err) },
		},
		{
			// The only node answers 503: the client gets the node's own status (MAG-4481).
			name: "read_upstream_error_status",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(503, relayEndNodeDown, 0)}}
			},
			body: relayEndRead,
			check: func(t *testing.T, result *common.RelayResult, err error) {
				require.Error(t, err)
				require.Equal(t, http.StatusServiceUnavailable, result.StatusCode)
			},
		},
		{
			// Every attempt is throttled: the client gets the node's own 429, no longer a router 503
			// (MAG-4481).
			name: "read_rate_limited",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(429, relayEndThrottled, 0)}}
			},
			body: relayEndRead,
			check: func(t *testing.T, result *common.RelayResult, err error) {
				require.Error(t, err)
				require.Equal(t, http.StatusTooManyRequests, result.StatusCode)
			},
		},
		{
			// The only node takes the request and never answers: 504, no longer a 500 carrying
			// "context deadline exceeded" (MAG-4481).
			name:    "read_no_answer_in_time",
			nodes:   func(*testing.T) []relayEndNode { return []relayEndNode{{"node-a", relayEndSilent}} },
			body:    relayEndRead,
			timeout: 1500 * time.Millisecond,
			check: func(t *testing.T, result *common.RelayResult, err error) {
				require.Error(t, err)
				require.Equal(t, http.StatusGatewayTimeout, result.StatusCode)
			},
		},
		{
			name:   "pinned_write",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndTxHash, 0)}, {"node-b", relayEndReply(200, relayEndTxHash, 0)}}
			},
			body:     relayEndWrite,
			metadata: []pairingtypes.Metadata{{Name: common.SELECT_PROVIDER_HEADER_NAME, Value: "node-b"}},
			check:    func(t *testing.T, result *common.RelayResult, err error) { require.NoError(t, err) },
		},
		{
			name: "pinned_provider_unavailable",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}
			},
			body:     relayEndRead,
			metadata: []pairingtypes.Metadata{{Name: common.SELECT_PROVIDER_HEADER_NAME, Value: "node-z"}},
			check:    func(t *testing.T, _ *common.RelayResult, err error) { require.Error(t, err) },
		},
		{
			name:  "rejected_no_providers",
			nodes: func(*testing.T) []relayEndNode { return nil },
			body:  relayEndRead,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.Error(t, err) },
		},
		{
			name: "rejected_unparsable_body",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}
			},
			body:  `{"jsonrpc":"2.0","method":`,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.Error(t, err) },
		},
		{
			name: "batch",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`, 0)}}
			},
			body:  `[{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"],"id":1},{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":2}]`,
			check: func(t *testing.T, _ *common.RelayResult, err error) { require.NoError(t, err) },
		},
		{
			// Two of three agree before the third answers: the round ends on the threshold.
			name:   "cross_validation_agreed",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{
					// One after another, so which answer is served and which is still out is fixed.
					{"node-a", relayEndReply(200, relayEndBalance, 0)},
					{"node-b", relayEndReply(200, relayEndBalance, 200*time.Millisecond)},
					{"node-c", relayEndReply(200, relayEndBalance, 2*time.Second)},
				}
			},
			body:     relayEndRead,
			metadata: relayEndCrossValidate(3, 2),
			check:    func(t *testing.T, _ *common.RelayResult, err error) { require.NoError(t, err) },
		},
		{
			name:   "cross_validation_no_agreement",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{
					{"node-a", relayEndReply(200, `{"jsonrpc":"2.0","id":1,"result":"0x10"}`, 0)},
					{"node-b", relayEndReply(200, `{"jsonrpc":"2.0","id":1,"result":"0x11"}`, 0)},
					{"node-c", relayEndReply(200, `{"jsonrpc":"2.0","id":1,"result":"0x12"}`, 0)},
				}
			},
			body:     relayEndRead,
			metadata: relayEndCrossValidate(3, 2),
			check:    func(t *testing.T, _ *common.RelayResult, err error) { require.Error(t, err) },
		},
		{
			name:   "cross_validation_insufficient_responses",
			fanOut: true,
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{
					{"node-a", relayEndReply(200, relayEndBalance, 0)},
					// After node-a's answer, so the round counts it whichever way it ends.
					{"node-b", relayEndReply(200, relayEndReverted, 200*time.Millisecond)},
					{"node-c", relayEndReply(200, relayEndReverted, 200*time.Millisecond)},
				}
			},
			body:     relayEndRead,
			metadata: relayEndCrossValidate(3, 2),
			check:    func(t *testing.T, _ *common.RelayResult, err error) { require.Error(t, err) },
		},
		{
			// The caller's headers ask for more participants than the router has providers: refused
			// before anything is sent, as the caller's to fix (MAG-6223).
			name: "cross_validation_insufficient_capacity",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}
			},
			body:     relayEndRead,
			metadata: relayEndCrossValidate(3, 2),
			check: func(t *testing.T, _ *common.RelayResult, err error) {
				require.ErrorIs(t, err, chainlib.ErrCrossValidationHeadersAskTooMuch)
			},
		},
		{
			// The operator's policy asks for more participants than the router has providers: refused
			// before anything is sent, and the router's to staff.
			name: "cross_validation_insufficient_capacity_policy",
			nodes: func(*testing.T) []relayEndNode {
				return []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}
			},
			body: relayEndRead,
			seed: func(t *testing.T, server *RPCSmartRouterServer, _ *provideroptimizer.ProviderOptimizer, _ map[string]string) {
				three, two := 3, 2
				resolver, err := NewCrossValidationPolicyResolver(CrossValidationConfig{Policies: []CrossValidationPolicyEntry{{
					ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, Method: "eth_getBalance",
					CrossValidationPolicy: CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &three}, AgreementThreshold: Bound{Floor: &two}},
				}}})
				require.NoError(t, err)
				server.crossValidationResolver = resolver
			},
			check: func(t *testing.T, _ *common.RelayResult, err error) {
				require.ErrorIs(t, err, routersession.PairingListEmptyError)
				require.NotErrorIs(t, err, chainlib.ErrCrossValidationHeadersAskTooMuch)
			},
		},
		{
			// The router takes a session on each of the three, the consistency check passes over the
			// two that lag, and one is short of the threshold: refused with nothing sent.
			name:     "cross_validation_refused_after_consistency_check",
			nodes:    relayEndThreeBalances,
			body:     relayEndRead,
			metadata: relayEndCrossValidate(3, 2),
			seed:     relayEndSeedTips(100, map[string]int64{"node-a": 100, "node-b": 50, "node-c": 50}),
			check:    relayEndRefusedUnsent,
		},
		{
			// Every one of the three lags, so the consistency check leaves no one to send to.
			name:     "cross_validation_refused_every_upstream_lagging",
			nodes:    relayEndThreeBalances,
			body:     relayEndRead,
			metadata: relayEndCrossValidate(3, 2),
			seed:     relayEndSeedTips(100, map[string]int64{"node-a": 50, "node-b": 50, "node-c": 50}),
			check:    relayEndRefusedUnsent,
		},
		{
			// Two of the three are known to be below the block the request names, so selection hands
			// back one session, short of the threshold before the consistency check runs.
			name:     "cross_validation_refused_below_requested_block",
			nodes:    relayEndThreeBalances,
			body:     `{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x3e8"],"id":1}`,
			metadata: relayEndCrossValidate(3, 2),
			seed: func(_ *testing.T, _ *RPCSmartRouterServer, optimizer *provideroptimizer.ProviderOptimizer, _ map[string]string) {
				optimizer.AppendSyncData("node-b", 999, provideroptimizer.SyncReference{})
				optimizer.AppendSyncData("node-c", 999, provideroptimizer.SyncReference{})
			},
			check: relayEndRefusedUnsent,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			var backups []relayEndNode
			if tc.backups != nil {
				backups = tc.backups(t)
			}
			optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
			server, urls := newRelayEndServerScoredBy(t, optimizer, "ETH1", spectypes.APIInterfaceJsonRPC, eth, tc.nodes(t), backups)
			// The tip store is process-wide and keyed by URL, so a port an earlier test used is cleared.
			for _, url := range urls {
				key := endpointtip.Key("ETH1", spectypes.APIInterfaceJsonRPC, url)
				endpointtip.Default().Remove(key)
				t.Cleanup(func() { endpointtip.Default().Remove(key) })
			}
			if tc.seed != nil {
				tc.seed(t, server, optimizer, urls)
			}
			guid := relayEndCaseGUID(tc.name)
			timeout := tc.timeout
			if timeout == 0 {
				timeout = relayEndShortWait
			}
			result, err := sendRelayEnd(t, server, guid, timeout, tc.url, tc.body, tc.metadata...)
			tc.check(t, result, err)
			requireRelayEndGolden(t, tc.name, normalizeRelayEnd(t, onlyRelayEnd(t, read(), guid), tc.fanOut))
			requireNoRetiredLine(t, guid)
		})
	}
}

// The consistency check passes over an upstream too far behind the chain tip. A read whose only
// primary lags goes to the synced backup; with no backup, the lagging primary is sent anyway as a
// stale fallback. The event names the skip, its lag, and the fallback.
func TestRelayEnd_ConsistencySkipAndStaleFallback(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	for _, tc := range []struct {
		name    string
		backups []relayEndNode
	}{
		{"read_skipped_lagging_upstream", []relayEndNode{{"node-b", relayEndReply(200, relayEndBalance, 0)}}},
		{"read_stale_fallback", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			primaries := []relayEndNode{{"node-a", relayEndReply(200, relayEndBalance, 0)}}
			server, urls := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, primaries, tc.backups)
			server.chainState = seedChainTip(100)
			tips := map[string]int64{"node-a": 50, "node-b": 100}
			for name, url := range urls {
				seedEndpointTip("ETH1", spectypes.APIInterfaceJsonRPC, url, tips[name])
				key := endpointtip.Key("ETH1", spectypes.APIInterfaceJsonRPC, url)
				t.Cleanup(func() { endpointtip.Default().Remove(key) })
			}
			guid := relayEndCaseGUID(tc.name)
			_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead)
			require.NoError(t, err)
			requireRelayEndGolden(t, tc.name, normalizeRelayEnd(t, onlyRelayEnd(t, read(), guid), false))
		})
	}
}

// Every shape a Cosmos submit answers in: a refusal anywhere in it decides, and a reply that names no
// code is not read as one.
func TestRelayEnd_CosmosTxOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, reply, codespace, log string
		code                        uint32
		found                       bool
	}{
		{"broadcast_tx_sync accepted", `{"jsonrpc":"2.0","id":1,"result":{"code":0,"log":"","hash":"AB"}}`, "", "", 0, true},
		{"broadcast_tx_sync refused", `{"jsonrpc":"2.0","id":1,"result":{"code":5,"codespace":"sdk","log":"insufficient funds"}}`, "sdk", "insufficient funds", 5, true},
		{"broadcast_tx_commit refused by the block", `{"result":{"check_tx":{"code":0},"tx_result":{"code":11,"codespace":"sdk","log":"out of gas"}}}`, "sdk", "out of gas", 11, true},
		{"broadcast_tx_commit before CometBFT 0.38", `{"result":{"check_tx":{"code":0},"deliver_tx":{"code":0}}}`, "", "", 0, true},
		{"broadcast_tx_commit refused at check", `{"result":{"check_tx":{"code":13,"codespace":"sdk","log":"insufficient fee"},"tx_result":{"code":0}}}`, "sdk", "insufficient fee", 13, true},
		{"REST refused", `{"tx_response":{"code":32,"codespace":"sdk","raw_log":"account sequence mismatch"}}`, "sdk", "", 32, true},
		{"a reply with no code", `{"jsonrpc":"2.0","id":1,"result":{"hash":"AB"}}`, "", "", 0, false},
		{"not JSON", `<html>bad gateway</html>`, "", "", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, _, found := cosmosTxOutcome([]byte(tc.reply))
			require.Equal(t, tc.found, found)
			if !found {
				return
			}
			require.Equal(t, tc.code, *result.Code)
			require.Equal(t, tc.codespace, result.Codespace)
			require.Equal(t, tc.log, result.Log)
		})
	}
	_, _, found := cosmosTxOutcome([]byte(`{"result":{"code":1,"log":"` + strings.Repeat("x", relayEndTxReplyLimit) + `"}}`))
	require.False(t, found, "a reply too large to be a submit's answer is not parsed")

	// The hash is wherever the submit's answer puts it, whether or not the reply names a code.
	for _, tc := range []struct{ name, reply string }{
		{"broadcast_tx_sync", `{"result":{"code":0,"hash":"AB12"}}`},
		{"broadcast_tx_commit", `{"result":{"check_tx":{"code":0},"tx_result":{"code":11},"hash":"AB12","height":"0"}}`},
		{"REST", `{"tx_response":{"code":32,"txhash":"AB12"}}`},
		{"a reply with no code", `{"result":{"hash":"AB12"}}`},
	} {
		_, hash, _ := cosmosTxOutcome([]byte(tc.reply))
		require.Equal(t, "AB12", hash, tc.name)
	}
}

// A Cosmos node refuses a transaction with a normal reply that carries the refusal's code, which the
// event reads, so a refused transaction is told from an accepted one. The client still gets the
// node's reply; the attempt is a node error (MAG-5323), named by the code.
func TestRelayEnd_TendermintTxRefused(t *testing.T) {
	rand.InitRandomSeed()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	read := captureRelayEnds(t)
	const refused = `{"jsonrpc":"2.0","id":1,"result":{"code":5,"data":"","log":"insufficient funds: 10uatom is smaller than 20uatom","codespace":"sdk","hash":"5C504ED4"}}`
	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, chainParser, relayEndNode{"node-a", relayEndReply(200, refused, 0)})
	guid := relayEndCaseGUID("tendermint_tx_refused")
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
	defer cancel()
	_, err = server.SendRelay(ctx, "", `{"jsonrpc":"2.0","method":"broadcast_tx_sync","params":{"tx":"CpIBCo8B"},"id":1}`, "", relayEndNoCustomerID, "", nil, nil)
	require.NoError(t, err, "the client gets the node's reply")
	requireRelayEndGolden(t, "tendermint_tx_refused", normalizeRelayEnd(t, onlyRelayEnd(t, read(), guid), false))
}

// A REST path is the api name, and the collector would rewrite it as /REDACTED with its slash.
func TestRelayEnd_RestWriteMethodKeepsItsPath(t *testing.T) {
	rand.InitRandomSeed()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceRest, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	read := captureRelayEnds(t)
	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, chainParser,
		relayEndNode{"node-a", relayEndReply(200, `{"tx_response":{"txhash":"5C504ED4","code":0}}`, 0)})
	const guid = 7100
	_, err = sendRelayEnd(t, server, guid, relayEndShortWait, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`)
	require.NoError(t, err)

	line := onlyRelayEnd(t, read(), guid)
	require.Contains(t, line, `"method":"cosmos/tx/v1beta1/txs"`)
	require.Equal(t, line, collectorBarePathRedaction.ReplaceAllString(line, "${1}REDACTED"), "the collector's path redaction leaves the line as it is")
	requireRelayEndGolden(t, "rest_write", normalizeRelayEnd(t, line, false))

	// The control: the same value with its slash is exactly what the collector rewrites.
	require.NotEqual(t, `"method":"/cosmos/tx/v1beta1/txs"`, collectorBarePathRedaction.ReplaceAllString(`"method":"/cosmos/tx/v1beta1/txs"`, "${1}REDACTED"))
}

// collectorBarePathRedaction is the fleet collector's bare-path stage, with the delimiter captured
// so a replacement keeps it, as the collector's non-capturing group does.
var collectorBarePathRedaction = regexp.MustCompile(`(^|[\s"=(])/[^\s"'` + "`" + `<>\\^{}|\[\],;)]+`)

func TestRelayEnd_CacheHit(t *testing.T) {
	rand.InitRandomSeed()
	primary, rcs := startCacheServerForTest(t)
	eth := ethJsonRPCParser(t)
	const body = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false],"id":7}`
	hashKey, _, err := ethProtocolMessage(t, eth, body, 0).HashCacheRequest("ETH1")
	require.NoError(t, err)

	for i, entry := range []struct{ name, data string }{
		{"cache_hit", `{"jsonrpc":"2.0","id":1,"result":{"number":"0x64"}}`},
		{"cache_hit_node_error", `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`},
	} {
		t.Run(entry.name, func(t *testing.T) {
			_, err := rcs.SetRelay(context.Background(), &pairingtypes.RelayCacheSet{
				RequestHash: hashKey, ChainId: "ETH1", RequestedBlock: 100, SeenBlock: 100,
				Response:         &pairingtypes.RelayReply{Data: []byte(entry.data), LatestBlock: 100},
				AverageBlockTime: int64(15 * time.Second), StatusCode: http.StatusOK,
			})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return directGetOn(rcs, "ETH1", hashKey, 100, 100).GetReply() != nil }, 3*time.Second, 25*time.Millisecond)

			read := captureRelayEnds(t)
			// The only upstream refuses connections, so an answer can only have come from the cache.
			server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, relayEndNode{"node-a", nil})
			server.cache = primary
			guid := uint64(7200 + i)
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body)
			require.NoError(t, err)
			require.Equal(t, common.CacheTierPrimary, result.CacheLookup.ServedTier)
			requireRelayEndGolden(t, entry.name, normalizeRelayEnd(t, onlyRelayEnd(t, read(), guid), false))
		})
	}
}

// relayEndUnit builds an event from hand-made inputs, for the rules no live relay reaches cheaply.
func relayEndUnit(t *testing.T, in relayEndInput) *relayEnd {
	t.Helper()
	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}}
	return server.buildRelayEnd(utils.WithUniqueIdentifier(context.Background(), 1), in)
}

func TestRelayEnd_RouterError(t *testing.T) {
	t.Run("a fault of the router's machinery", func(t *testing.T) {
		fault := routerFault{errors.New("ProcessRelaySend channel closed unexpectedly")}
		end := relayEndUnit(t, relayEndInput{err: fmt.Errorf("failed processing responses from RPC endpoints: %w", fault), cause: fault, start: time.Now()})
		require.Equal(t, relayOutcomeRouterError, end.outcome)
		require.Equal(t, common.RouterErrorRelayProcessingFailed.Name, end.errorCode)
		require.Equal(t, "ProcessRelaySend channel closed unexpectedly", end.errorText)
	})
	t.Run("neither an answer nor an error", func(t *testing.T) {
		end := relayEndUnit(t, relayEndInput{start: time.Now()})
		require.Equal(t, relayOutcomeRouterError, end.outcome)
	})
	t.Run("the mark survives the error wrapping the state machine does", func(t *testing.T) {
		require.True(t, isRouterFault(fmt.Errorf("batch: %w", routerFault{errors.New("RelayPrivateData is nil")})))
		require.False(t, isRouterFault(routersession.PairingListEmptyError))
	})
}

func TestRelayEnd_ErrorCodeRules(t *testing.T) {
	cases := []struct {
		name     string
		cause    error
		result   *common.RelayResult
		attempts relayEndAttempts
		want     string
	}{
		{"empty pool", utils.FormatError("ETH1 could not get a provider address", routersession.PairingListEmptyError), nil, nil, common.RouterErrorNoProviders.Name},
		{"every endpoint disabled", routersession.AllProviderEndpointsDisabledError, nil, nil, common.RouterErrorAllEndpointsDisabled.Name},
		{"pinned provider unavailable", utils.FormatError("Selected provider not available", routersession.SelectedProviderUnavailableError), nil, nil, common.RouterErrorProviderUnavailable.Name},
		{"pinned provider already failed", routersession.SelectedProviderAlreadyFailedError, nil, nil, common.RouterErrorProviderUnavailable.Name},
		{"batch too large", chainlib.ErrBatchRequestSizeExceeded, nil, nil, common.RouterErrorBatchSizeExceeded.Name},
		// validateCrossValidationCapacity wraps the empty-pool sentinel, so the reason has to win.
		{"cross-validation cannot be staffed", utils.FormatError("requested cross-validation maxParticipants exceeds available candidate endpoints", routersession.PairingListEmptyError), &common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonInsufficientCapacity}, nil, common.RouterErrorInsufficientProviders.Name},
		{"cross-validation disagreed", errors.New("cross-validation failed"), &common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement}, nil, common.RouterErrorHashConsensusError.Name},
		{"the budget ran out", context.DeadlineExceeded, nil, nil, common.RouterErrorContextDeadline.Name},
		{"the last attempt's code", errors.New("failed relay, insufficient results"), nil, relayEndAttempts{{errorCode: "PROTOCOL_CONNECTION_REFUSED"}, {}, {errorCode: "PROTOCOL_CONNECTION_RESET"}, {}}, "PROTOCOL_CONNECTION_RESET"},
		{"nothing to name", errors.New("invalid character"), nil, nil, ""},
		// A relay none of whose attempts went out is the router's verdict on them (MAG-5134), even when
		// the cause names a lookup's timeout; one attempt that went out leaves it to the rules after.
		{
			"every attempt not sent", fmt.Errorf("failed relay, insufficient results: %w", context.DeadlineExceeded), nil,
			relayEndAttempts{{outcome: attemptOutcomeNotSent, notSentVerdict: common.RouterErrorNodeUnimplemented}, {outcome: attemptOutcomeNotSent, notSentVerdict: common.RouterErrorNodeUnimplemented}},
			common.RouterErrorNodeUnimplemented.Name,
		},
		{
			"one attempt went out", fmt.Errorf("failed relay, insufficient results: %w", context.DeadlineExceeded), nil,
			relayEndAttempts{{outcome: attemptOutcomeNotSent, notSentVerdict: common.RouterErrorNodeUnimplemented}, {outcome: attemptOutcomeTimeout, errorCode: "PROTOCOL_CONTEXT_DEADLINE"}},
			common.RouterErrorContextDeadline.Name,
		},
		// A relay that asked no upstream opened no connection, so its error, the router's refusal of the
		// request, names no connection fault, by its words or by an io sentinel a parser wrapped.
		// Only the budget or the caller's going away is read from it.
		{"a refusal's text says unexpected EOF", errors.New("failed to parse request: unexpected EOF"), nil, nil, ""},
		{"a refusal's text names a reset", errors.New(`bad value "connection reset by peer"`), nil, nil, ""},
		{"a parser's error wraps io.ErrUnexpectedEOF", fmt.Errorf("could not read the body: %w", io.ErrUnexpectedEOF), nil, nil, ""},
		{"the caller went away before dispatch", fmt.Errorf("selecting a provider: %w", context.Canceled), nil, nil, common.RouterErrorContextCanceled.Name},
		{"an attempt went out and the connection closed", fmt.Errorf("failed relay, insufficient results: %w", io.ErrUnexpectedEOF), nil, relayEndAttempts{{outcome: attemptOutcomeTransportError}}, common.RouterErrorConnectionClosed.Name},
		// The router's refusals of a gRPC body the method cannot read, the caller's mistake.
		{"a gRPC body that is not a protobuf message", fmt.Errorf("%w: %w", chainlib.GrpcRequestNotProtobufError, io.ErrUnexpectedEOF), nil, nil, common.RouterErrorUserInvalidParams.Name},
		{"gRPC JSON the method cannot read", fmt.Errorf("%w: unexpected EOF", routersession.ErrGRPCRequestNotValidJSON), nil, nil, common.RouterErrorUserInvalidParams.Name},
		{
			"gRPC JSON every attempt refused unsent", fmt.Errorf("%w: unexpected EOF", routersession.ErrGRPCRequestNotValidJSON), nil,
			relayEndAttempts{{outcome: attemptOutcomeNotSent, notSentVerdict: common.RouterErrorUserInvalidParams, errorCode: common.RouterErrorUserInvalidParams.Name}},
			common.RouterErrorUserInvalidParams.Name,
		},
		// Beside an attempt that went out, a body refusal decides nothing by itself, and its words are the
		// parser's ("unexpected EOF"), not a connection's: the attempts' own codes name the relay's.
		{
			"gRPC JSON one provider refused after another's connection failed", fmt.Errorf("%w: unexpected EOF", routersession.ErrGRPCRequestNotValidJSON), nil,
			relayEndAttempts{
				{outcome: attemptOutcomeNotSent, notSentVerdict: common.RouterErrorUserInvalidParams, errorCode: common.RouterErrorUserInvalidParams.Name},
				{outcome: attemptOutcomeTransportError, errorCode: common.RouterErrorConnectionReset.Name},
			},
			common.RouterErrorConnectionReset.Name,
		},
		// The budget or the caller's going away is read from such an error by its sentinel only. Its words
		// can be the caller's: a refusal can repeat what the request said, and a body refusal quotes the
		// value its parser could not read. So the words alone name neither, nor does a remote gRPC status
		// that says so.
		{"the budget's words before dispatch, without its sentinel", fmt.Errorf("selecting a provider: %v", context.DeadlineExceeded), nil, nil, ""},
		{"the caller's going away in words before dispatch, without its sentinel", fmt.Errorf("selecting a provider: %v", context.Canceled), nil, nil, ""},
		{"a refusal that repeats the words of a deadline", errors.New(`no collection serves "context deadline exceeded"`), nil, nil, ""},
		{"a remote gRPC deadline before dispatch", errors.New("rpc error: code = DeadlineExceeded desc = context deadline exceeded"), nil, nil, ""},
		{
			"gRPC JSON whose value says canceled, refused beside another provider's reset",
			fmt.Errorf("%w: %v", routersession.ErrGRPCRequestNotValidJSON, errors.New(`invalid value for int32 type: "context canceled"`)), nil,
			relayEndAttempts{
				{outcome: attemptOutcomeNotSent, notSentVerdict: common.RouterErrorUserInvalidParams, errorCode: common.RouterErrorUserInvalidParams.Name},
				{outcome: attemptOutcomeTransportError, errorCode: common.RouterErrorConnectionReset.Name},
			},
			common.RouterErrorConnectionReset.Name,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, relayEndErrorCode(tc.cause, tc.result, tc.attempts))
		})
	}
}

func TestRelayEnd_AttemptsFollowTheDispatchHistory(t *testing.T) {
	reply := &pairingtypes.RelayReply{Data: []byte(`{}`)}
	successes := []common.RelayResult{
		{ProviderInfo: common.ProviderInfo{ProviderAddress: "node-b"}, Reply: reply, AttemptLatency: 40 * time.Millisecond},
	}
	protocolErrors := []relaycore.RelayError{
		{
			Err: errors.New("dial tcp: connection refused"), ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"}, RouterError: common.RouterErrorConnectionRefused,
			Response: &relaycore.RelayResponse{RelayResult: common.RelayResult{AttemptLatency: 2 * time.Millisecond}},
		},
	}

	// node-a failed, node-b answered, and node-a's second attempt has not come back.
	start := time.Now()
	dispatches := []routersession.Dispatch{
		{Provider: "node-a", Batch: 0, At: start.Add(time.Millisecond)},
		{Provider: "node-b", Batch: 1, At: start.Add(30 * time.Millisecond)},
		{Provider: "node-a", Batch: 2, At: start.Add(60 * time.Millisecond)},
	}
	attempts := relayEndAttemptsOf(dispatches, start, successes, nil, protocolErrors, false, nil)
	require.Len(t, attempts, 3)
	require.Equal(t, []string{"node-a", "node-b", "node-a"}, []string{attempts[0].upstream, attempts[1].upstream, attempts[2].upstream})
	require.Equal(t, attemptOutcomeTransportError, attempts[0].outcome)
	require.Equal(t, "PROTOCOL_CONNECTION_REFUSED", attempts[0].errorCode)
	require.Equal(t, attemptOutcomeOK, attempts[1].outcome)
	require.Equal(t, 40*time.Millisecond, attempts[1].latency)
	require.Equal(t, attemptOutcomeCancelled, attempts[2].outcome, "the router stopped waiting for it")
	require.Zero(t, attempts[2].latency, "an attempt with no result has no latency to report")
	for i, want := range []time.Duration{time.Millisecond, 30 * time.Millisecond, 60 * time.Millisecond} {
		require.True(t, attempts[i].sent)
		require.Equal(t, i, attempts[i].batch, "each went out in its own batch")
		require.Equal(t, want, attempts[i].sentAfter, "silent or not, an attempt's send time is known")
	}

	cached := relayEndAttemptsOf(nil, start, []common.RelayResult{{Reply: reply, CacheLookup: common.CacheLookupReport{ServedTier: common.CacheTierPrimary}}}, nil, nil, false, nil)
	require.Len(t, cached, 1)
	require.False(t, cached[0].sent, "a cache hit was never sent, so it has no batch")

	ranOut := relayEndAttemptsOf([]routersession.Dispatch{{Provider: "node-a", At: start}}, start, nil, nil, nil, true, nil)
	require.Equal(t, attemptOutcomeTimeout, ranOut[0].outcome, "silent when the budget ran out")
}

// A node's reply settles its upstream, so only a transport error names why a write is unknown, as in
// writeOutcomeIsUnknown, even when the reply's classification carries MayHaveReachedNode.
func TestRelayEnd_WriteUnknownCodeComesFromATransportError(t *testing.T) {
	nodeReply := relayEndNodeErrorAttempt(relaycore.RelayError{
		Err: errors.New("something odd"), RouterError: common.RouterErrorUnknown,
		Response: &relaycore.RelayResponse{RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"}}},
	}, nil)
	require.True(t, common.RouterErrorUnknown.MayHaveReachedNode, "the case under test")
	reset := relayEndProtocolErrorAttempt(relaycore.RelayError{
		Err: errors.New("connection reset by peer"), RouterError: common.RouterErrorConnectionReset,
		ProviderInfo: common.ProviderInfo{ProviderAddress: "node-b"},
	}, false, nil)

	require.Equal(t, common.RouterErrorConnectionReset.Name, relayEndWriteUnknownCode(nil, relayEndAttempts{nodeReply, reset}, false))
	require.Equal(t, common.RouterErrorContextDeadline.Name, relayEndWriteUnknownCode(nil, relayEndAttempts{nodeReply, reset}, true))
}

// A REST write's copy that met a redirect the router did not follow may have run (MAG-6236), so
// NODE_URL_REFUSED names why the write is unknown. It is named by the redirect, not by the code: a
// GraphQL url's 404 is NODE_URL_REFUSED too, and only a chain's write rows (Sui's) leave a write
// open on it.
func TestRelayEnd_WriteUnknownCodeNamesARedirectNotFollowed(t *testing.T) {
	refused := func(cause error) relayEndAttempt {
		return relayEndProtocolErrorAttempt(relaycore.RelayError{
			Err:          common.NewRouterErrorWrapping(common.RouterErrorNodeURLRefused, cause),
			RouterError:  common.RouterErrorNodeURLRefused,
			ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"},
		}, false, nil)
	}
	require.Equal(t, common.RouterErrorNodeURLRefused.Name, relayEndWriteUnknownCode(nil, relayEndAttempts{refused(routersession.ErrRedirectNotFollowed)}, false))
	require.Empty(t, relayEndWriteUnknownCode(nil, relayEndAttempts{refused(errors.New("the url answered 404"))}, false))
}

func TestRelayEnd_AttemptOutcomes(t *testing.T) {
	rateLimited := relayEndNodeErrorAttempt(relaycore.RelayError{
		Err: errors.New("too many requests"), RouterError: common.RouterErrorNodeRateLimited,
		Response: &relaycore.RelayResponse{RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"}, IsRateLimited: true}},
	}, nil)
	require.Equal(t, attemptOutcomeRateLimited, rateLimited.outcome)
	require.Equal(t, "node-a", rateLimited.upstream)
	require.Equal(t, common.RouterErrorNodeRateLimited.Retryable, rateLimited.retryable())
	unclassified := relayEndNodeErrorAttempt(relaycore.RelayError{Err: errors.New("odd"), Response: &relaycore.RelayResponse{}}, nil)
	require.Equal(t, common.RouterErrorUnknown.Name, unclassified.errorCode)
	require.Equal(t, common.RouterErrorUnknown.Retryable, unclassified.retryable(), "an unclassified error takes UNKNOWN_ERROR's verdict")

	for _, tc := range []struct {
		name         string
		err          error
		routerError  *common.RouterError
		ranOutOfRoad bool
		want         string
	}{
		{"a hedge loser", context.Canceled, common.RouterErrorContextCanceled, false, attemptOutcomeCancelled},
		{"cancelled when the budget ran out", context.Canceled, common.RouterErrorContextCanceled, true, attemptOutcomeTimeout},
		{"a deadline", context.DeadlineExceeded, common.RouterErrorContextDeadline, false, attemptOutcomeTimeout},
		{"a 429", common.StatusCodeError429, common.RouterErrorRateLimited, false, attemptOutcomeRateLimited},
		{"a reset", errors.New("connection reset by peer"), common.RouterErrorConnectionReset, false, attemptOutcomeTransportError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt := relayEndProtocolErrorAttempt(relaycore.RelayError{Err: tc.err, RouterError: tc.routerError, ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"}}, tc.ranOutOfRoad, nil)
			require.Equal(t, tc.want, attempt.outcome)
			require.Equal(t, tc.routerError.Name, attempt.errorCode)
			require.Equal(t, tc.routerError.Retryable, attempt.retryable(), "the registry's verdict, as the narrative lines print it")
		})
	}
}

// A read its only attempt answered is the common case and carries no attempts; anything else does.
func TestRelayEnd_ListsAttempts(t *testing.T) {
	ok := relayEndAttempt{outcome: attemptOutcomeOK}
	failed := relayEndAttempt{outcome: attemptOutcomeTransportError}
	cancelled := relayEndAttempt{outcome: attemptOutcomeCancelled}
	for _, tc := range []struct {
		name string
		end  relayEnd
		want bool
	}{
		{"a read its only attempt answered", relayEnd{outcome: relayOutcomeOK, attempts: relayEndAttempts{ok}}, false},
		{"a cache hit with nothing sent", relayEnd{outcome: relayOutcomeOK}, false},
		{"a read that recovered on another upstream", relayEnd{outcome: relayOutcomeOK, attempts: relayEndAttempts{failed, ok}}, true},
		{"a hedge whose loser was called off", relayEnd{outcome: relayOutcomeOK, attempts: relayEndAttempts{ok, cancelled}}, true},
		{"an ok whose only attempt failed", relayEnd{outcome: relayOutcomeOK, attempts: relayEndAttempts{failed}}, true},
		{"a write", relayEnd{stateful: true, outcome: relayOutcomeOK, attempts: relayEndAttempts{ok}}, true},
		{"a failure", relayEnd{outcome: relayOutcomeNoAnswer}, true},
	} {
		require.Equal(t, tc.want, tc.end.listsAttempts(), tc.name)
	}
}

func TestRelayEnd_MethodNeverStartsWithASlash(t *testing.T) {
	const byURL, inRequest = true, false
	require.Equal(t, "cosmos/tx/v1beta1/txs", relayEndMethod("/cosmos/tx/v1beta1/txs", byURL))
	require.Equal(t, "cosmos/bank/v1beta1/balances/{address}", relayEndMethod("/cosmos/bank/v1beta1/balances/{address}", byURL))
	require.Equal(t, "sui.rpc.v2.LedgerService/GetServiceInfo", relayEndMethod("sui.rpc.v2.LedgerService/GetServiceInfo", inRequest))
	require.Equal(t, "eth_call", relayEndMethod("eth_call", inRequest))
	require.Equal(t, "eth_getBalance&eth_chainId", relayEndMethod("eth_getBalance&eth_chainId", inRequest))
	require.Equal(t, "", relayEndMethod("", inRequest), "only a request that did not parse has no method")
	require.Equal(t, "/", relayEndMethod("/", byURL), "a REST api named the root path")
	require.Equal(t, `"method":"/"`, collectorBarePathRedaction.ReplaceAllString(`"method":"/"`, "${1}REDACTED"), "the collector leaves a lone slash alone")

	// An unlisted name is what the client sent: kept where the request names the method itself,
	// withheld where it is a URL's path or query, however many segments it has.
	require.Equal(t, "Default-eth_notAMethod", relayEndMethod("Default-eth_notAMethod", inRequest))
	require.Equal(t, "Default-/pkg.v1.Svc/Missing", relayEndMethod("Default-/pkg.v1.Svc/Missing", inRequest))
	require.Equal(t, "status&Default-not_a_method", relayEndMethod("status&Default-not_a_method", inRequest), "a batch is a body")
	require.Equal(t, "Default-REDACTED", relayEndMethod("Default-/v1/AbC123SecretKey/status", byURL))
	require.Equal(t, "Default-REDACTED", relayEndMethod("Default-AbC123SecretKey", byURL), "a single-segment URI path has no slash")
	// A request named by URL is one request: its unlisted name is withheld whole, whatever the path holds.
	require.Equal(t, "Default-REDACTED", relayEndMethod("Default-/v1/x&AbC123SecretKey/status", byURL))
	require.Equal(t, "Default-REDACTED", relayEndMethod("Default-x&AbC123SecretKey", byURL), "a URI path")

	capped := relayEndMethod(strings.Repeat("eth_getBalance&", 200), inRequest)
	require.LessOrEqual(t, len(capped), relayEndMethodLimit+len("...truncated..."))
}

// An unlisted REST path is relayed, and the event names it without the path the client sent.
func TestRelayEnd_UnlistedRestPathIsWithheld(t *testing.T) {
	rand.InitRandomSeed()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceRest, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	read := captureRelayEnds(t)
	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, chainParser, relayEndNode{"node-a", relayEndReply(200, `{}`, 0)})
	const guid = 7101
	_, err = sendRelayEnd(t, server, guid, relayEndShortWait, "/v1/AbC123SecretKey/status?apikey=AbC123SecretKey", "")
	require.NoError(t, err)

	line := onlyRelayEnd(t, read(), guid)
	require.Contains(t, line, `"method":"Default-REDACTED"`)
	require.NotContains(t, line, "AbC123SecretKey")
}

// Which interfaces name the api by URL. Tendermint decides per request; the live test below covers it.
func TestRelayEnd_NamedByURL(t *testing.T) {
	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceGraphQL, spectypes.APIInterfaceGrpc} {
		require.False(t, relayEndNamedByURL(nil, apiInterface), apiInterface)
	}
	require.True(t, relayEndNamedByURL(nil, spectypes.APIInterfaceRest))
	require.True(t, relayEndNamedByURL(nil, "an interface added later"), "an unknown interface withholds rather than leaks")
}

// Tendermint names the method in a JSON-RPC body over POST or WebSocket, and in the URL on a URI
// request. Only the URL form is withheld.
func TestRelayEnd_TendermintUnlistedMethod(t *testing.T) {
	rand.InitRandomSeed()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	read := captureRelayEnds(t)
	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, chainParser,
		relayEndNode{"node-a", relayEndReply(200, `{"jsonrpc":"2.0","id":1,"result":{}}`, 0)})

	for _, tc := range []struct {
		name, url, body, method string
		guid                    uint64
	}{
		{"JSON-RPC body", "", `{"jsonrpc":"2.0","method":"not_a_method","params":[],"id":1}`, "Default-not_a_method", 7300},
		{"URI", "not_a_method/AbC123SecretKey?apikey=AbC123SecretKey", "", "Default-REDACTED", 7301},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// As the Tendermint listener calls it: no connection type, and a URI request's path and
			// query as the url.
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), tc.guid), relayEndShortWait)
			defer cancel()
			_, _ = server.SendRelay(ctx, tc.url, tc.body, "", relayEndNoCustomerID, "", nil, nil)

			line := onlyRelayEnd(t, read(), tc.guid)
			require.Equal(t, tc.method, relayEndField(t, line, "method"))
			require.NotContains(t, line, "AbC123SecretKey")
		})
	}
}

// The free-text fields go through the router's own redactor before they are written.
func TestRelayEnd_TextIsRedactedAndCapped(t *testing.T) {
	text := relayEndText(`Post "https://eth-mainnet.example.com/v2/AbC123SecretKey": dial tcp: connection refused`)
	require.NotContains(t, text, "AbC123SecretKey")
	require.Contains(t, text, "eth-mainnet.example.com")
	require.LessOrEqual(t, len(relayEndText(strings.Repeat("x", 4*relayEndTextLimit))), relayEndTextLimit+len("...truncated..."))
}
