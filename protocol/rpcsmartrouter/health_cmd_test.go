package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// healthy/unhealthy row builders for the rollup tests.
func okRow() healthEndpointResult {
	return healthEndpointResult{
		Name: "p", ChainID: "ETH1", APIInterface: "jsonrpc", SpecValid: true, Ok: true,
		Verifications: []healthVerification{{Name: "chain-id", Ok: true}},
	}
}

func failRow() healthEndpointResult {
	return healthEndpointResult{
		Name: "p", ChainID: "ETH1", APIInterface: "jsonrpc", SpecValid: true, Ok: false,
		Verifications: []healthVerification{{Name: "archive", Extension: "archive", Ok: false, Error: "block not found"}},
	}
}

func TestBuildHealthReport_AllHealthy(t *testing.T) {
	report := buildHealthReport([]healthEndpointResult{okRow(), okRow()}, nil)
	assert.True(t, report.Ok)
	assert.Nil(t, report.Error)
	assert.Len(t, report.Results, 2)
}

func TestBuildHealthReport_OneUnhealthyFlipsTopLevel(t *testing.T) {
	// A single failed endpoint makes the top-level ok false, but the run still completed
	// (error stays nil — the failure is data, not a fatal setup error).
	report := buildHealthReport([]healthEndpointResult{okRow(), failRow()}, nil)
	assert.False(t, report.Ok)
	assert.Nil(t, report.Error)
	assert.Len(t, report.Results, 2)
}

func TestBuildHealthReport_FatalError(t *testing.T) {
	report := buildHealthReport(nil, errors.New("config file not found"))
	assert.False(t, report.Ok)
	require.NotNil(t, report.Error)
	assert.Equal(t, "config file not found", *report.Error)
	// Results is always a non-nil array so consumers can iterate unconditionally.
	assert.NotNil(t, report.Results)
	assert.Len(t, report.Results, 0)
}

func TestBuildHealthReport_EmptyResultsIsHealthyArray(t *testing.T) {
	report := buildHealthReport([]healthEndpointResult{}, nil)
	assert.True(t, report.Ok)
	assert.NotNil(t, report.Results)
	assert.Len(t, report.Results, 0)
}

// applyValidation maps one node url's own results into its row: a url that was not
// reached is not ok even with no check failed, and any failed check — Warning
// severity included — makes the row not ok.
func TestApplyValidation(t *testing.T) {
	t.Run("every check passed", func(t *testing.T) {
		row := healthEndpointResult{Verifications: []healthVerification{}}
		applyValidation(&row, chainlib.NodeURLValidation{
			LatestBlock: 5324700,
			Verifications: []chainlib.VerificationResult{
				{Name: "chain-id", Severity: "Fail", Ok: true},
				{Name: "pruning", Extension: "archive", Severity: "Fail", Ok: true},
			},
		})
		assert.True(t, row.Ok)
		assert.Equal(t, int64(5324700), row.LatestBlock)
		assert.Equal(t, []string{"archive"}, row.Extensions)
		assert.Equal(t, "Fail", row.Verifications[1].Severity)
	})
	t.Run("a failed warning still fails the row", func(t *testing.T) {
		row := healthEndpointResult{Verifications: []healthVerification{}}
		applyValidation(&row, chainlib.NodeURLValidation{
			Verifications: []chainlib.VerificationResult{{Name: "tokens-owner-indexed", Severity: "Warning", Ok: false, Error: "unavailable"}},
		})
		assert.False(t, row.Ok)
	})
	t.Run("an add-on the spec does not define fails the row and names it", func(t *testing.T) {
		row := healthEndpointResult{Verifications: []healthVerification{}}
		applyValidation(&row, chainlib.NodeURLValidation{
			Verifications:   []chainlib.VerificationResult{{Name: "chain-id", Severity: "Fail", Ok: true}},
			UnknownServices: []string{"archiv"},
		})
		assert.False(t, row.Ok)
		assert.Equal(t, "addons the spec does not define: archiv", row.Error)
	})
	t.Run("an unreachable url is not ok with no check run", func(t *testing.T) {
		row := healthEndpointResult{Verifications: []healthVerification{}}
		applyValidation(&row, chainlib.NodeURLValidation{Error: "connect: connection refused", LatestBlock: -1})
		assert.False(t, row.Ok)
		assert.Equal(t, "connect: connection refused", row.Error)
	})
	t.Run("a failed height read is reported", func(t *testing.T) {
		row := healthEndpointResult{Verifications: []healthVerification{}}
		applyValidation(&row, chainlib.NodeURLValidation{LatestBlock: -1, LatestBlockError: "head unavailable"})
		assert.Equal(t, int64(-1), row.LatestBlock)
		assert.Equal(t, "head unavailable", row.LatestBlockError)
	})
}

func TestRouterVerdict(t *testing.T) {
	admitted := routerVerdict(chainlib.NodeURLValidation{RefusedServices: []string{"archive"}}, nil)
	assert.Equal(t, healthRouterVerdict{Verdict: routerAdmitted, RefusedServices: []string{"archive"}}, admitted)

	throttled := routerVerdict(chainlib.NodeURLValidation{Throttled: "429 Too Many Requests"}, nil)
	assert.Equal(t, routerUnknown, throttled.Verdict, "a rate limit decides nothing")

	partly := routerVerdict(chainlib.NodeURLValidation{ThrottledServices: []string{"trace"}}, nil)
	assert.Equal(t, routerAdmitted, partly.Verdict)
	assert.Contains(t, partly.Reason, "trace")

	onlyThrottled := routerVerdict(chainlib.NodeURLValidation{}, fmt.Errorf("no node url verified serving the root path: %w", commonlib.StatusCodeError429))
	assert.Equal(t, routerUnknown, onlyThrottled.Verdict)

	refused := routerVerdict(chainlib.NodeURLValidation{Refused: true, Refusal: "chain-id verification failed: 401"}, nil)
	assert.Equal(t, routerRefused, refused.Verdict)
	assert.Equal(t, "chain-id verification failed: 401", refused.Reason)

	excluded := routerVerdict(chainlib.NodeURLValidation{}, errors.New("no node url left serving the root path: 401"))
	assert.Equal(t, routerExcluded, excluded.Verdict)
	assert.NotNil(t, excluded.RefusedServices, "always an array")
}

func TestTransportForURL(t *testing.T) {
	cases := map[string]string{
		"https://ethereum-rpc.publicnode.com": "http",
		"http://127.0.0.1:8545":               "http",
		"wss://ethereum-rpc.publicnode.com":   "ws",
		"ws://localhost:8546":                 "ws",
		"WSS://EthNode/Path":                  "ws",
		"grpc.example.com:443":                "other",
		"127.0.0.1:9090":                      "other",
	}
	for url, want := range cases {
		assert.Equalf(t, want, transportForURL(url), "transport for %q", url)
	}
}

// Stdout must be a single, parseable JSON document with a stable shape.
func TestHealthReport_JSONShape(t *testing.T) {
	report := buildHealthReport([]healthEndpointResult{
		{
			Name: "eth-publicnode", ChainID: "ETH1", APIInterface: "jsonrpc",
			URL: "wss://ethereum-rpc.publicnode.com", Transport: "ws",
			Addons: []string{}, Extensions: []string{"archive"},
			SpecValid: true, LatestBlock: 2030011, Ok: false,
			Verifications: []healthVerification{
				{Name: "chain-id", Severity: "Fail", Ok: true},
				{Name: "pruning", Severity: "Fail", Ok: false, Error: "block not found"},
			},
			Router: healthRouterVerdict{Verdict: routerRefused, RefusedServices: []string{}, Reason: "pruning verification failed"},
		},
	}, nil)

	raw, err := json.Marshal(report)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))

	// Envelope keys present and typed as the consumer expects.
	assert.Contains(t, decoded, "ok")
	assert.Contains(t, decoded, "error")
	assert.Contains(t, decoded, "results")
	assert.Nil(t, decoded["error"]) // null, not omitted — uniform envelope

	results, ok := decoded["results"].([]any)
	require.Truef(t, ok, "results must be an array, got %T", decoded["results"])
	require.Len(t, results, 1)
	row, ok := results[0].(map[string]any)
	require.Truef(t, ok, "result row must be an object, got %T", results[0])
	for _, key := range []string{"name", "chainId", "apiInterface", "url", "transport", "addons", "extensions", "specValid", "latestBlock", "ok", "verifications", "router"} {
		assert.Containsf(t, row, key, "result row must carry %q", key)
	}
	assert.Equal(t, "ws", row["transport"])
	assert.Equal(t, false, row["ok"])
	verdict, ok := row["router"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, routerRefused, verdict["verdict"])
	assert.Equal(t, []any{}, verdict["refusedServices"])
	verifications, ok := row["verifications"].([]any)
	require.True(t, ok)
	verification, ok := verifications[1].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "Fail", verification["severity"])
}

func TestNonNilStrings(t *testing.T) {
	assert.Equal(t, []string{}, nonNilStrings(nil))
	assert.Equal(t, []string{"a"}, nonNilStrings([]string{"a"}))
}

func TestSortedKeys(t *testing.T) {
	got := sortedKeys(map[string]struct{}{"archive": {}, "debug": {}, "": {}})
	assert.Equal(t, []string{"", "archive", "debug"}, got)
}

// The inline gRPC flags reach the inline url only when given: unset, the dial tries
// plaintext first and upgrades to TLS when that fails.
func TestHealthInlineGrpcAuthFlags(t *testing.T) {
	flags := CreateHealthCobraCommand().Flags()
	assert.Equal(t, commonlib.AuthConfig{}, grpcAuthConfigFromFlags(flags))

	require.NoError(t, flags.Set("use-tls", "true"))
	require.NoError(t, flags.Set("allow-insecure-connection", "true"))
	assert.Equal(t, commonlib.AuthConfig{UseTLS: true, AllowInsecure: true}, grpcAuthConfigFromFlags(flags))
}

// An inline probe has no provider name, and the url stands in for it. It is printed
// redacted like the url column: vendors put the key in the path or the query.
func TestCollectHealthProviders_InlineNameIsRedacted(t *testing.T) {
	const keyed = "https://eth.example.com/v2/0123456789abcdef0123456789abcdef"
	providers, err := collectHealthProviders([]string{keyed, "ETH1", "jsonrpc"}, false, commonlib.AuthConfig{UseTLS: true, AllowInsecure: true})
	require.NoError(t, err)
	require.Len(t, providers, 1)
	assert.NotContains(t, providers[0].name, "0123456789abcdef")
	assert.Equal(t, keyed, providers[0].nodeUrls[0].Url, "the url itself is dialed as given")
	assert.True(t, providers[0].nodeUrls[0].AuthConfig.UseTLS, "inline grpc flags reach the node url")
	assert.True(t, providers[0].nodeUrls[0].AuthConfig.AllowInsecure)
}

// healthConfigWarnings runs the health command's config read over yaml and returns what it logged.
func healthConfigWarnings(t *testing.T, yaml string) string {
	t.Helper()
	config := filepath.Join(t.TempDir(), "router.yml")
	require.NoError(t, os.WriteFile(config, []byte(yaml), 0o600))
	var logged bytes.Buffer
	t.Cleanup(utils.SetStdLogger(zerolog.New(&logged)))
	providers, err := collectHealthProviders([]string{config}, false, commonlib.AuthConfig{})
	require.NoError(t, err)
	require.NotEmpty(t, providers, "the config is probed anyway")
	return logged.String()
}

// This command is what an operator reaches for when a config misbehaves, so it reports what the
// router's boot does with a gRPC grpc-config (MAG-5134), the same verdict, and still probes every
// url: a url the router refuses, while the router starts on the rest.
func TestCollectHealthProviders_WarnsOfAGRPCNodeURLTheRouterRefuses(t *testing.T) {
	logged := healthConfigWarnings(t, `endpoints:
  - chain-id: "COSMOSHUB"
    api-interface: "grpc"
    network-address: "127.0.0.1:0"
direct-rpc:
  - name: "cosmos-grpc"
    chain-id: "COSMOSHUB"
    api-interface: "grpc"
    node-urls:
      - url: "grpcs://cosmos-grpc.example:443"
      - url: "grpcs://cosmos-grpc-file.example:443"
        grpc-config:
          descriptor-source: "file"
`)
	require.Contains(t, logged, "the router will refuse this gRPC node url for its config")
	require.Contains(t, logged, "descriptor-set-path is required")
}

// A url with no scheme is refused at boot for it (MAG-6219), and health says so. The probe itself dials
// a bare host:port, as boot verification does, so its row alone would read healthy.
func TestCollectHealthProviders_WarnsOfAGRPCNodeURLWithoutAScheme(t *testing.T) {
	logged := healthConfigWarnings(t, `endpoints:
  - chain-id: "COSMOSHUB"
    api-interface: "grpc"
    network-address: "127.0.0.1:0"
direct-rpc:
  - name: "cosmos-grpc"
    chain-id: "COSMOSHUB"
    api-interface: "grpc"
    node-urls:
      - url: "grpcs://cosmos-grpc.example:443"
      - url: "cosmos-grpc-bare.example:443"
`)
	require.Contains(t, logged, "the router will refuse this gRPC node url for its config")
	require.Contains(t, logged, "the url needs a grpcs:// scheme")
	require.NotContains(t, logged, "cosmos-grpc-bare.example", "a log line names the node by its fingerprint")
}

// A chain every static gRPC url of which has an invalid grpc-config keeps them, as boot keeps them:
// the router starts as it always did, and health says the url fails every request before dialing
// rather than that it is refused (MAG-5134).
func TestCollectHealthProviders_AChainWhoseEveryStaticURLIsInvalidStarts(t *testing.T) {
	logged := healthConfigWarnings(t, `endpoints:
  - chain-id: "COSMOSHUB"
    api-interface: "grpc"
    network-address: "127.0.0.1:0"
direct-rpc:
  - name: "cosmos-grpc"
    chain-id: "COSMOSHUB"
    api-interface: "grpc"
    node-urls:
      - url: "grpcs://cosmos-grpc.example:443"
        grpc-config:
          descriptor-source: "file"
`)
	require.Contains(t, logged, "the router runs this gRPC node url other than its config reads")
	require.Contains(t, logged, "fails every request before dialing")
	require.NotContains(t, logged, "will refuse")
}

// Hybrid with no descriptor-set-path runs as reflection alone, as boot runs it: health warns of it and
// does not say the router refuses it.
func TestCollectHealthProviders_HybridWithoutAPathRunsAsReflection(t *testing.T) {
	logged := healthConfigWarnings(t, `endpoints:
  - chain-id: "COSMOSHUB"
    api-interface: "grpc"
    network-address: "127.0.0.1:0"
direct-rpc:
  - name: "cosmos-grpc"
    chain-id: "COSMOSHUB"
    api-interface: "grpc"
    node-urls:
      - url: "grpcs://cosmos-grpc.example:443"
        grpc-config:
          descriptor-source: "hybrid"
`)
	require.Contains(t, logged, "the router runs this gRPC node url other than its config reads")
	require.Contains(t, logged, "runs as reflection alone")
	require.NotContains(t, logged, "refuse")
}

// --- the per-url probe, against local upstreams ---------------------------------

func healthProbe(t *testing.T, chainID string, skipWebsocket bool, timeout time.Duration, urls ...commonlib.NodeUrl) []healthEndpointResult {
	t.Helper()
	provider := healthProvider{name: "p", chainID: chainID, apiInterface: "jsonrpc", nodeUrls: urls}
	return probeProvider(context.Background(), provider, healthOptions{
		staticSpecPaths: []string{"../../specs/"},
		timeout:         timeout,
		skipWebsocket:   skipWebsocket,
		concurrency:     1,
	})
}

// A dead https url beside a working socket: its checks go to the https url, so the
// https row fails and the socket row stands for the socket alone. The router drops
// the provider — a socket serves no unary traffic.
func TestHealth_EachUrlAnswersForItself(t *testing.T) {
	up := newFakeUpstreams(t)
	rows := healthProbe(t, "ETH1", false, 20*time.Second,
		commonlib.NodeUrl{Url: up.httpURL("/a/" + upDead)},
		commonlib.NodeUrl{Url: up.wsURL("/a/" + upArchive)},
	)
	require.Len(t, rows, 2)

	httpRow, wsRow := rows[0], rows[1]
	assert.False(t, httpRow.Ok, "the dead https url fails its own checks")
	require.NotEmpty(t, httpRow.Verifications)
	for _, v := range httpRow.Verifications {
		assert.Falsef(t, v.Ok, "%s ran against the dead url", v.Name)
	}
	assert.True(t, wsRow.Ok, "the socket passes its own checks")
	assert.Positive(t, wsRow.LatestBlock, "the socket's height is its own")
	assert.Contains(t, up.methods("http", "/a/"+upDead), "eth_chainId", "chain-id reached the https url")
	assert.Contains(t, up.methods("ws", "/a/"+upArchive), "eth_chainId", "chain-id reached the socket too")

	for _, row := range rows {
		assert.Equal(t, routerExcluded, row.Router.Verdict)
		assert.Contains(t, row.Router.Reason, "no node url left serving the root path")
	}
}

// A socket that answers only subscriptions fails the checks sent over it, and the
// router refuses that socket alone; with --skip-websocket-verification it is only dialed.
func TestHealth_SubscriptionOnlySocket(t *testing.T) {
	up := newFakeUpstreams(t)
	urls := []commonlib.NodeUrl{{Url: up.httpURL("/b/" + upArchive)}, {Url: up.wsURL("/b/" + upSubOnly)}}

	rows := healthProbe(t, "ETH1", false, 20*time.Second, urls...)
	require.Len(t, rows, 2)
	assert.True(t, rows[0].Ok)
	assert.Equal(t, routerAdmitted, rows[0].Router.Verdict)
	assert.False(t, rows[1].Ok)
	assert.Equal(t, routerRefused, rows[1].Router.Verdict)

	rows = healthProbe(t, "ETH1", true, 20*time.Second, urls...)
	require.Len(t, rows, 2)
	assert.True(t, rows[1].Ok, "dialed only: the handshake is the whole check")
	assert.Empty(t, rows[1].Verifications)
	assert.Equal(t, routerAdmitted, rows[1].Router.Verdict)
}

// base + archive + socket, all healthy: the archive check runs on the archive url over
// http. Routed by extension it asked for {archive, websocket}, which no url serves.
func TestHealth_ArchiveBesideASocketIsCheckedOverHTTP(t *testing.T) {
	up := newFakeUpstreams(t)
	rows := healthProbe(t, "ETH1", false, 20*time.Second,
		commonlib.NodeUrl{Url: up.httpURL("/c/" + upArchive)},
		commonlib.NodeUrl{Url: up.httpURL("/c/" + upArchive), Addons: []string{"archive"}},
		commonlib.NodeUrl{Url: up.wsURL("/c/" + upArchive)},
	)
	require.Len(t, rows, 3)
	for _, row := range rows {
		assert.Truef(t, row.Ok, "%s %v: %+v", row.Transport, row.Addons, row.Verifications)
		assert.Equal(t, routerAdmitted, row.Router.Verdict)
	}
	assert.Equal(t, []string{"archive"}, rows[1].Extensions)
}

// Two plain https urls are two rows with two verdicts, whichever order they come in.
func TestHealth_TwoPlainUrlsAreCheckedApart(t *testing.T) {
	for _, deadFirst := range []bool{true, false} {
		up := newFakeUpstreams(t)
		dead := commonlib.NodeUrl{Url: up.httpURL("/d/" + upDead)}
		good := commonlib.NodeUrl{Url: up.httpURL("/d/" + upArchive)}
		urls := []commonlib.NodeUrl{good, dead}
		if deadFirst {
			urls = []commonlib.NodeUrl{dead, good}
		}
		rows := healthProbe(t, "ETH1", true, 20*time.Second, urls...)
		byURL := map[string]healthEndpointResult{}
		for i, row := range rows {
			byURL[urls[i].Url] = row
		}
		assert.False(t, byURL[dead.Url].Ok)
		assert.Equal(t, routerRefused, byURL[dead.Url].Router.Verdict)
		assert.True(t, byURL[good.Url].Ok)
		assert.Equal(t, routerAdmitted, byURL[good.Url].Router.Verdict)
		assert.Contains(t, up.methods("http", "/d/"+upDead), "eth_chainId", "the dead url was asked")
	}
}

// A url whose methods list leaves out a check's method takes the verdict of the provider's url that
// runs it, and its row names that url in checked_on (MAG-5861). Its own chain is asked of it, and
// carries no checked_on.
func TestHealth_ARestrictedUrlNamesTheUrlItsChecksRanOn(t *testing.T) {
	up := newFakeUpstreams(t)
	restricted := commonlib.NodeUrl{Url: up.httpURL("/r/" + upArchive), Methods: []string{"eth_call"}}
	sibling := commonlib.NodeUrl{Url: up.httpURL("/s/" + upArchive)}
	rows := healthProbe(t, "ETH1", true, 20*time.Second, restricted, sibling)
	require.Len(t, rows, 2)
	checks := map[string]healthVerification{}
	for _, v := range rows[0].Verifications {
		if v.Extension == "" {
			checks[v.Name] = v
		}
	}
	at := metrics.NodeLogName("p", sibling.Url)
	assert.Empty(t, checks["chain-id"].CheckedOn, "asked of the url itself")
	assert.Equal(t, at, checks["pruning"].CheckedOn)
	assert.Equal(t, at, checks["trustless-rpc"].CheckedOn)
	for _, v := range rows[1].Verifications {
		assert.Empty(t, v.CheckedOn, "the sibling ran its own checks")
	}

	raw, err := json.Marshal(rows[0].Verifications)
	require.NoError(t, err)
	var decoded []map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))
	byName := map[string]map[string]any{}
	for _, v := range decoded {
		name, ok := v["name"].(string)
		require.True(t, ok)
		if v["extension"] == "" {
			byName[name] = v
		}
	}
	assert.Equal(t, at, byName["pruning"]["checked_on"])
	assert.NotContains(t, byName["chain-id"], "checked_on", "omitted when the url was asked")
	assert.NotContains(t, up.methods("http", "/r/"+upArchive), "eth_getCode")
}

// A failed head read fails the checks measured against the head — they are not run
// against a height that was never read — and leaves the others to answer. What the
// router does with the url follows the head read's reply (rulebook Q156): a -32000 decided
// nothing about the node, and the url is held, admitted as a route's last url (MAG-6424);
// a node that does not know the method fails, and the provider is excluded.
func TestHealth_HeadFailureFailsTheChecksThatNeedIt(t *testing.T) {
	up := newFakeUpstreams(t)
	for _, tc := range []struct {
		personality string
		verdict     string
	}{
		{upNoHead, routerAdmitted},
		{upHeadUnknown, routerExcluded},
	} {
		t.Run(tc.personality, func(t *testing.T) {
			rows := healthProbe(t, "ETH1", true, 20*time.Second, commonlib.NodeUrl{Url: up.httpURL("/e/" + tc.personality)})
			require.Len(t, rows, 1)
			row := rows[0]
			assert.False(t, row.Ok)
			assert.Equal(t, int64(-1), row.LatestBlock)
			assert.Contains(t, row.LatestBlockError, "Failed")
			checks := map[string]healthVerification{}
			for _, v := range row.Verifications {
				checks[v.Name] = v
			}
			assert.True(t, checks["chain-id"].Ok)
			assert.False(t, checks["pruning"].Ok)
			assert.Contains(t, checks["pruning"].Error, "latest block unavailable")
			assert.Equal(t, tc.verdict, row.Router.Verdict)
			if tc.verdict == routerAdmitted {
				assert.Contains(t, row.Router.Reason, "these checks decided nothing about the node (pruning)")
			}
		})
	}
}

// A failed Warning check fails the row and carries its severity, and the router
// admits the url anyway.
func TestHealth_WarningSeverityIsCarried(t *testing.T) {
	up := newFakeUpstreams(t)
	rows := healthProbe(t, "SOLANA", true, 20*time.Second, commonlib.NodeUrl{Url: up.httpURL("/f/" + upSolana)})
	require.Len(t, rows, 1)
	row := rows[0]
	assert.False(t, row.Ok)
	var warned bool
	for _, v := range row.Verifications {
		if !v.Ok {
			assert.Equal(t, "Warning", v.Severity, v.Name)
			warned = true
		}
	}
	assert.True(t, warned)
	assert.Equal(t, routerAdmitted, row.Router.Verdict)
}

// A check the deadline cut off says so, and so does every check after it: none reads
// as the connector's own "connector is closed".
// health reads a standalone url's base traffic as the router does. Beside a dead base url it
// leaves nothing serving base, so the provider is excluded; and a standalone url whose only
// add-on failed keeps nothing, so it is refused (MAG-4231).
func TestHealth_AStandaloneUrlServesNoBasePath(t *testing.T) {
	up := newFakeUpstreams(t)
	debugOnly := commonlib.NodeUrl{Url: up.httpURL("/s/" + upDebug), Addons: []string{"debug"}, StandaloneAddons: true}
	rows := healthProbe(t, "ETH1", true, 20*time.Second, commonlib.NodeUrl{Url: up.httpURL("/s/" + upDead)}, debugOnly)
	require.Len(t, rows, 2)
	assert.Equal(t, routerExcluded, rows[0].Router.Verdict)
	assert.Equal(t, routerExcluded, rows[1].Router.Verdict)
	assert.True(t, rows[1].Ok, "the debug url's own checks pass")

	noDebug := commonlib.NodeUrl{Url: up.httpURL("/s/" + upArchive), Addons: []string{"debug"}, StandaloneAddons: true}
	rows = healthProbe(t, "ETH1", true, 20*time.Second, commonlib.NodeUrl{Url: up.httpURL("/s/" + upArchive)}, noDebug)
	require.Len(t, rows, 2)
	assert.Equal(t, routerAdmitted, rows[0].Router.Verdict)
	assert.Equal(t, routerRefused, rows[1].Router.Verdict, "debug is all it declares, and it failed")
}

// A socket that accepts and never answers its handshake is cut off by the deadline while it is
// dialed. The row says so, as it does for a check the deadline cut off, and reads no height.
func TestHealth_ACutOffDialNamesTheDeadline(t *testing.T) {
	rows := healthProbe(t, "ETH1", true, 1500*time.Millisecond, commonlib.NodeUrl{Url: stalledSocket(t)})
	require.Len(t, rows, 1)
	assert.Contains(t, rows[0].Error, "verification deadline exceeded")
	assert.Contains(t, rows[0].Error, "connect:")
	assert.Equal(t, int64(-1), rows[0].LatestBlock)
	assert.False(t, rows[0].Ok)
}

func TestHealth_DeadlineNamesItself(t *testing.T) {
	up := newFakeUpstreams(t)
	rows := healthProbe(t, "ETH1", true, 2*time.Second, commonlib.NodeUrl{Url: up.httpURL("/g/" + upSlowChain)})
	require.Len(t, rows, 1)
	require.NotEmpty(t, rows[0].Verifications)
	for _, v := range rows[0].Verifications {
		assert.Falsef(t, v.Ok, v.Name)
		assert.Containsf(t, v.Error, "deadline exceeded", "%s: %s", v.Name, v.Error)
		assert.NotContains(t, v.Error, "connector is closed")
	}
}

// --- bounding the run ------------------------------------------------------------

func TestRunHealthProbes_CapsConcurrency(t *testing.T) {
	var inFlight, peak atomic.Int32
	restore := stubProbe(func(context.Context, healthProvider, healthOptions) []healthEndpointResult {
		now := inFlight.Add(1)
		for {
			old := peak.Load()
			if now <= old || peak.CompareAndSwap(old, now) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		inFlight.Add(-1)
		return []healthEndpointResult{okRow()}
	})
	defer restore()

	providers := make([]healthProvider, 9)
	results := runHealthProbes(context.Background(), providers, healthOptions{concurrency: 3, timeout: time.Second})
	assert.Len(t, results, 9)
	assert.LessOrEqual(t, peak.Load(), int32(3))
}

// A provider that never reports is timed out on its own deadline, however long the
// providers ahead of it in the queue took.
func TestRunHealthProbes_WedgedProviderTimesOut(t *testing.T) {
	release := make(chan struct{})
	restore := stubProbe(func(_ context.Context, p healthProvider, _ healthOptions) []healthEndpointResult {
		if p.name == "wedged" {
			<-release
		}
		return []healthEndpointResult{okRow()}
	})
	defer restore()
	defer close(release)

	providers := []healthProvider{
		{name: "fine"},
		{name: "wedged", nodeUrls: []commonlib.NodeUrl{{Url: "https://wedged.example.com"}}},
	}
	start := time.Now()
	results := runHealthProbes(context.Background(), providers, healthOptions{concurrency: 1, timeout: 10 * time.Millisecond})
	assert.Less(t, time.Since(start), 2*time.Second)
	require.Len(t, results, 2)
	assert.True(t, results[0].Ok)
	assert.False(t, results[1].Ok)
	assert.Contains(t, results[1].Error, "probe timed out")
	assert.Equal(t, routerUnknown, results[1].Router.Verdict)
}

func stubProbe(fn func(context.Context, healthProvider, healthOptions) []healthEndpointResult) (restore func()) {
	savedProbe, savedGrace := healthProbeFn, healthDeadlineGrace
	healthProbeFn, healthDeadlineGrace = fn, 10*time.Millisecond
	return func() { healthProbeFn, healthDeadlineGrace = savedProbe, savedGrace }
}

// A url whose head read failed (MAG-4278): the checks that need no head (here chain-id, passing)
// keep their own verdict, the head-dependent ones are failed as "latest block unavailable", and the
// row is not ok, keeps no height and says why. The report's top-level ok is false, and an endpoint
// failure is data, not a fatal error.
func TestHealthRollup_FailedHeadReadIsANotOkRowWithNoHeight(t *testing.T) {
	row := healthEndpointResult{URL: "https://x", Addons: []string{}, Verifications: []healthVerification{}}
	applyValidation(&row, chainlib.NodeURLValidation{
		URL:              "https://x",
		LatestBlock:      spectypes.NOT_APPLICABLE,
		LatestBlockError: "GET_BLOCKNUM failed sending chainMessage",
		Verifications: []chainlib.VerificationResult{
			{Name: "chain-id", Ok: true},
			{Name: "pruning", Ok: false, Error: "latest block unavailable: GET_BLOCKNUM failed sending chainMessage"},
		},
	})
	require.False(t, row.Ok)
	require.Equal(t, spectypes.NOT_APPLICABLE, row.LatestBlock)
	require.Equal(t, "GET_BLOCKNUM failed sending chainMessage", row.LatestBlockError)
	require.Len(t, row.Verifications, 2, "every check the pass reported is in the JSON")
	require.True(t, row.Verifications[0].Ok, "the head-free check keeps its own verdict")

	report := buildHealthReport([]healthEndpointResult{row}, nil)
	require.False(t, report.Ok)
	require.Nil(t, report.Error, "an endpoint failure is data, not a fatal error")
}

// TestEndpointsForProviders reduces probe targets to the distinct (chain, api) pairs the cross-validation
// preflight matches policies against, so a policy for an interface the config does serve is not reported
// as unserved just because two providers share it.
func TestEndpointsForProviders(t *testing.T) {
	got := endpointsForProviders([]healthProvider{
		{name: "a", chainID: "ETH1", apiInterface: "jsonrpc"},
		{name: "b", chainID: "ETH1", apiInterface: "jsonrpc"},
		{name: "c", chainID: "COSMOSHUB", apiInterface: "rest"},
	})
	require.Len(t, got, 2, "the two ETH1/jsonrpc providers collapse to one endpoint")
	pairs := map[string]bool{}
	for _, e := range got {
		pairs[e.ChainID+"/"+e.ApiInterface] = true
	}
	require.True(t, pairs["ETH1/jsonrpc"])
	require.True(t, pairs["COSMOSHUB/rest"])
}

// TestHealthCommand_RejectsUnbootableCrossValidation drives the real health command against a config whose
// cross-validation policy names a chain/api no endpoint serves. The router refuses to boot on it, so the
// diagnostic command an operator reaches for to find out why must fail too, non-zero (MAG-3604).
// The command's RunE sets the process's log format and level, and the tests after this one run at
// the package's: debug, as text.
func TestHealthCommand_RejectsUnbootableCrossValidation(t *testing.T) {
	t.Run("the command fails", testHealthCommandRejectsUnbootableCrossValidation)
	require.True(t, utils.IsDebugEnabled(), "the health command left the process above debug")
	require.False(t, utils.JsonFormat, "the health command left the process logging JSON")
}

func testHealthCommandRejectsUnbootableCrossValidation(t *testing.T) {
	jsonFormat := utils.JsonFormat
	t.Cleanup(func() {
		utils.JsonFormat = jsonFormat        // first: SetGlobalLoggingLevel builds the sink in this format
		utils.SetGlobalLoggingLevel("debug") // utils' package default
	})

	dir := t.TempDir()
	cfg := dir + "/router.yml"
	require.NoError(t, os.WriteFile(cfg, []byte(
		"direct-rpc:\n"+
			"  - name: sim-1\n"+
			"    chain-id: ETH1\n"+
			"    api-interface: jsonrpc\n"+
			"    node-urls:\n"+
			"      - url: http://127.0.0.1:1\n"+
			"cross-validation:\n"+
			"  policies:\n"+
			"    - chain-id: ETH1\n"+
			"      api-interface: json-rpc\n"+ // typo: the served interface is jsonrpc
			"      method: eth_getBalance\n"+
			"      enabled: true\n"), 0o600))

	cmd := CreateHealthCobraCommand()
	cmd.SetArgs([]string{cfg, "--use-static-spec", "../../specs/ethereum.json"})
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	err := cmd.Execute()
	require.Error(t, err, "a config the router would refuse to boot must fail the health command")
	require.ErrorContains(t, err, "cross-validation")
	require.ErrorContains(t, err, "no endpoint serves")
}
