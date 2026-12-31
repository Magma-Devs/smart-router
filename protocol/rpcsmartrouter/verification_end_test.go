package rpcsmartrouter

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Keys planted in a failing provider's url, by path and by query: neither may reach the event.
const (
	verificationEndPathKey  = "pathkey7f3a91d0"
	verificationEndQueryKey = "querykeyc52e08b4"
)

// captureVerificationEnd sends stderr's sink to a buffer at --log-level warn, and returns a reader
// for the verification_end lines written since: the event is written at every level.
func captureVerificationEnd(t *testing.T) func() []string {
	t.Helper()
	sink := &lockedBuffer{}
	t.Cleanup(utils.SetStdLogger(zerolog.New(sink).Level(zerolog.WarnLevel)))
	return func() []string {
		var lines []string
		for _, line := range strings.Split(sink.String(), "\n") {
			if strings.Contains(line, `"event":"verification_end"`) {
				lines = append(lines, line)
			}
		}
		return lines
	}
}

// lockedBuffer is a buffer the connectors' goroutines can log to while the test reads it.
type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func namedProvider(name string, urls ...commonlib.NodeUrl) *routersession.RPCStaticProviderEndpoint {
	provider := staticProvider("ETH1", urls...)
	provider.Name = name
	return provider
}

// The event as docs/VERIFICATION-END-EVENT.md declares it. decodeVerificationEnd refuses a field
// outside these.
type verificationEndLine struct {
	Level             string                    `json:"level"`
	Message           string                    `json:"message"`
	Time              int64                     `json:"time"`
	Event             string                    `json:"event"`
	Schema            int                       `json:"schema"`
	Trigger           string                    `json:"trigger"`
	Chain             string                    `json:"chain"`
	APIInterface      string                    `json:"api_interface"`
	DurationMS        *int64                    `json:"duration_ms"`
	ServingTier       string                    `json:"serving_tier"`
	PrimaryConfigured int                       `json:"primary_configured"`
	PrimaryAdmitted   int                       `json:"primary_admitted"`
	BackupConfigured  int                       `json:"backup_configured"`
	BackupAdmitted    int                       `json:"backup_admitted"`
	ChecksFailed      int                       `json:"checks_failed"`
	Providers         []verificationEndLineProv `json:"providers"`
}

type verificationEndLineProv struct {
	ID              string                     `json:"id"`
	Tier            string                     `json:"tier"`
	Verdict         string                     `json:"verdict"`
	RefusedBy       *string                    `json:"refused_by"`
	Reason          *string                    `json:"reason"`
	DurationMS      *int64                     `json:"duration_ms"`
	URLs            int                        `json:"urls"`
	URLsRefused     []string                   `json:"urls_refused"`
	URLsHeld        []string                   `json:"urls_held"`
	ServicesRefused []map[string]string        `json:"services_refused"`
	Checks          []verificationEndLineCheck `json:"checks"`
}

type verificationEndLineCheck struct {
	Check     string   `json:"check"`
	Addon     string   `json:"addon"`
	Extension string   `json:"extension"`
	Result    string   `json:"result"`
	Reason    string   `json:"reason,omitempty"`
	Severity  string   `json:"severity,omitempty"`
	URLs      []string `json:"urls,omitempty"`
}

func decodeVerificationEnd(t *testing.T, line string) verificationEndLine {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(line))
	decoder.DisallowUnknownFields()
	var event verificationEndLine
	require.NoError(t, decoder.Decode(&event), "every field is declared: %s", line)
	return event
}

// providerOf is the provider with this id in the event.
func (e verificationEndLine) providerOf(t *testing.T, id string) verificationEndLineProv {
	t.Helper()
	for _, p := range e.Providers {
		if p.ID == id {
			return p
		}
	}
	require.Failf(t, "no provider in the event", "id %q", id)
	return verificationEndLineProv{}
}

// checkOf is the provider's check with this name, add-on and extension.
func (p verificationEndLineProv) checkOf(t *testing.T, name, addon, extension string) verificationEndLineCheck {
	t.Helper()
	for _, c := range p.Checks {
		if c.Check == name && c.Addon == addon && c.Extension == extension {
			return c
		}
	}
	require.Failf(t, "no such check", "%s %q %q in %v", name, addon, extension, p.Checks)
	return verificationEndLineCheck{}
}

func (p verificationEndLineProv) failedChecks() int {
	failed := 0
	for _, c := range p.Checks {
		if c.Result == "fail" {
			failed++
		}
	}
	return failed
}

// One listener's startup verification, against fake nodes: a static provider that passes every
// check, one that answers another chain's id, and a backup whose archive url is a pruned node.
// The run writes one verification_end with each provider's verdict, check by check.
func TestVerificationEnd_StartupVerdictPerProvider(t *testing.T) {
	up := newFakeUpstreams(t)
	read := captureVerificationEnd(t)

	wrongChainURL := up.httpURL("/"+verificationEndPathKey+"/"+upWrongChain) + "?apikey=" + verificationEndQueryKey
	good := namedProvider("node-good", commonlib.NodeUrl{Url: up.httpURL("/good/" + upArchive)})
	wrongChain := namedProvider("node-wrong-chain", commonlib.NodeUrl{Url: wrongChainURL})
	pruned := namedProvider("node-pruned", commonlib.NodeUrl{Url: up.httpURL("/pruned/" + upPruned), Addons: []string{"archive"}})

	failedStatic, _, failedBackup, _ := verifyProvidersAtStartup(t.Context(),
		[]*routersession.RPCStaticProviderEndpoint{good, wrongChain}, []*routersession.RPCStaticProviderEndpoint{pruned},
		&routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}, liveParser(t, "ETH1", true), nil)
	require.Len(t, failedStatic, 1)
	require.Contains(t, failedStatic, wrongChain)
	require.Empty(t, failedBackup)

	lines := read()
	require.Len(t, lines, 1, "one event per run, written at --log-level warn")
	line := lines[0]
	event := decodeVerificationEnd(t, line)

	require.Equal(t, "info", event.Level)
	require.Equal(t, "verification_end", event.Message)
	require.Equal(t, "verification_end", event.Event)
	require.Equal(t, 1, event.Schema)
	require.Equal(t, "startup", event.Trigger)
	require.Equal(t, "ETH1", event.Chain)
	require.Equal(t, "jsonrpc", event.APIInterface)
	require.NotNil(t, event.DurationMS)
	require.Equal(t, "primary", event.ServingTier)
	require.Equal(t, 2, event.PrimaryConfigured)
	require.Equal(t, 1, event.PrimaryAdmitted)
	require.Equal(t, 1, event.BackupConfigured)
	require.Equal(t, 1, event.BackupAdmitted)
	require.Len(t, event.Providers, 3)

	passing := event.providerOf(t, "node-good")
	require.Equal(t, "primary", passing.Tier)
	require.Equal(t, "admitted", passing.Verdict)
	require.Nil(t, passing.RefusedBy)
	require.Nil(t, passing.Reason)
	require.NotNil(t, passing.DurationMS)
	require.Equal(t, 1, passing.URLs)
	require.Equal(t, []string{}, passing.URLsRefused)
	require.NotEmpty(t, passing.Checks)
	for _, c := range passing.Checks {
		require.Equal(t, verificationEndLineCheck{Check: c.Check, Addon: c.Addon, Extension: c.Extension, Result: "pass"}, c)
	}
	require.Equal(t, "pass", passing.checkOf(t, "chain-id", "", "").Result)

	failing := event.providerOf(t, "node-wrong-chain")
	fingerprint := metrics.URLFingerprint(wrongChainURL)
	require.Equal(t, "primary", failing.Tier)
	require.Equal(t, "refused", failing.Verdict)
	require.Equal(t, "chain-id", *failing.RefusedBy)
	require.Equal(t, "mismatch", *failing.Reason)
	require.Equal(t, []string{fingerprint}, failing.URLsRefused)
	require.Equal(t, verificationEndLineCheck{
		Check: "chain-id", Result: "fail", Reason: "mismatch", Severity: "Fail", URLs: []string{fingerprint},
	}, failing.checkOf(t, "chain-id", "", ""))

	backup := event.providerOf(t, "node-pruned")
	require.Equal(t, "backup", backup.Tier)
	require.Equal(t, "admitted", backup.Verdict, "a failed archive check costs the archive service, not the provider")
	require.Equal(t, []string{}, backup.URLsRefused)
	require.Equal(t, []map[string]string{{"service": "archive", "check": "pruning"}}, backup.ServicesRefused)
	require.Equal(t, verificationEndLineCheck{
		Check: "pruning", Extension: "archive", Result: "fail", Reason: "mismatch", Severity: "PartialFail",
		URLs: []string{metrics.URLFingerprint(pruned.NodeUrls[0].Url)},
	}, backup.checkOf(t, "pruning", "", "archive"))
	require.Equal(t, passing.failedChecks()+failing.failedChecks()+backup.failedChecks(), event.ChecksFailed)
	require.Equal(t, 2, event.ChecksFailed)

	// Nothing the config could put a secret in: no url, host, port, key or reply.
	leaks := []string{
		verificationEndPathKey, verificationEndQueryKey, "apikey", "127.0.0.1", up.http.Listener.Addr().String(),
		"http", "ws:", "0x89", "wrongchain", "pruned/",
	}
	for _, leak := range leaks {
		require.NotContains(t, line, leak)
	}
}

// A provider whose urls cannot work as given is refused before any check runs: it is in the
// event with the check that refused it and no checks, and a listener left with no provider
// reports dark.
func TestVerificationEnd_RefusedBeforeAnyCheck(t *testing.T) {
	up := newFakeUpstreams(t)
	read := captureVerificationEnd(t)

	socketOnly := namedProvider("node-socket-only", commonlib.NodeUrl{Url: up.wsURL("/"+verificationEndPathKey+"/"+upArchive) + "?apikey=" + verificationEndQueryKey})
	failedStatic, _, _, _ := verifyProvidersAtStartup(t.Context(), []*routersession.RPCStaticProviderEndpoint{socketOnly}, nil,
		&routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}, liveParser(t, "ETH1", true), nil)
	require.Contains(t, failedStatic, socketOnly)

	lines := read()
	require.Len(t, lines, 1)
	event := decodeVerificationEnd(t, lines[0])
	require.Equal(t, "dark", event.ServingTier)
	require.Equal(t, 1, event.PrimaryConfigured)
	require.Equal(t, 0, event.PrimaryAdmitted)
	require.Equal(t, 0, event.BackupConfigured)
	provider := event.providerOf(t, "node-socket-only")
	require.Equal(t, "refused", provider.Verdict)
	require.Equal(t, "config", *provider.RefusedBy)
	require.Equal(t, "config", *provider.Reason)
	require.Equal(t, 0, provider.URLs)
	require.Empty(t, provider.Checks)
	for _, leak := range []string{verificationEndPathKey, verificationEndQueryKey, "127.0.0.1", up.ws.Listener.Addr().String(), "ws:"} {
		require.NotContains(t, lines[0], leak)
	}
}

// answeringStatus is a node that answers every request with status.
func answeringStatus(t *testing.T, status int) string {
	t.Helper()
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":"refused"}`))
	}))
	t.Cleanup(node.Close)
	return node.URL
}

// Each reason comes from where the check failed: a node that refuses the request with a 401 or a
// 403 is unauthorized, one that fails it with a 500 is request_failed, and one that answers a debug
// check with a JSON-RPC error is node_error. A 500 decided nothing about the node, so its url is
// held and the provider admitted on it (rulebook Q156, MAG-6424). A url the config lists twice, as a
// base and an archive entry, is asked twice and named once.
func TestVerificationEnd_ReasonsAndAURLListedTwice(t *testing.T) {
	up := newFakeUpstreams(t)
	read := captureVerificationEnd(t)

	refusing := namedProvider("node-401", commonlib.NodeUrl{Url: up.httpURL("/401/" + upDead)})
	forbidden := namedProvider("node-403", commonlib.NodeUrl{Url: answeringStatus(t, http.StatusForbidden) + "/eth"})
	failing := namedProvider("node-500", commonlib.NodeUrl{Url: answeringStatus(t, http.StatusInternalServerError) + "/eth"})
	noDebug := namedProvider("node-no-debug", commonlib.NodeUrl{Url: up.httpURL("/nodebug/" + upArchive), Addons: []string{"debug"}})
	twiceURL := up.httpURL("/twice/" + upWrongChain)
	twice := namedProvider("node-twice", commonlib.NodeUrl{Url: twiceURL}, commonlib.NodeUrl{Url: twiceURL, Addons: []string{"archive"}})
	verifyProvidersAtStartup(t.Context(), []*routersession.RPCStaticProviderEndpoint{refusing, forbidden, failing, noDebug, twice}, nil,
		&routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}, liveParser(t, "ETH1", true), nil)

	lines := read()
	require.Len(t, lines, 1)
	event := decodeVerificationEnd(t, lines[0])

	for id, reason := range map[string]string{"node-401": "unauthorized", "node-403": "unauthorized"} {
		refused := event.providerOf(t, id)
		require.Equal(t, "refused", refused.Verdict, id)
		require.Equal(t, "chain-id", *refused.RefusedBy, id)
		require.Equal(t, reason, *refused.Reason, id)
		require.Equal(t, reason, refused.checkOf(t, "chain-id", "", "").Reason, id)
	}
	held := event.providerOf(t, "node-500")
	require.Equal(t, "admitted", held.Verdict)
	require.Nil(t, held.RefusedBy)
	require.Equal(t, []string{metrics.URLFingerprint(failing.NodeUrls[0].Url)}, held.URLsHeld)
	require.Empty(t, held.URLsRefused)
	require.Equal(t, "request_failed", held.checkOf(t, "chain-id", "", "").Reason)

	debug := event.providerOf(t, "node-no-debug")
	require.Equal(t, "admitted", debug.Verdict)
	require.Equal(t, []map[string]string{{"service": "debug", "check": "enabled"}}, debug.ServicesRefused)
	require.Equal(t, verificationEndLineCheck{
		Check: "enabled", Addon: "debug", Result: "fail", Reason: "node_error", Severity: "PartialFail",
		URLs: []string{metrics.URLFingerprint(noDebug.NodeUrls[0].Url)},
	}, debug.checkOf(t, "enabled", "debug", ""))

	listedTwice := event.providerOf(t, "node-twice")
	fingerprint := metrics.URLFingerprint(twiceURL)
	require.Equal(t, "refused", listedTwice.Verdict)
	require.Equal(t, 2, listedTwice.URLs, "each entry is asked")
	require.Equal(t, []string{fingerprint}, listedTwice.URLsRefused, "one url, named once")
	require.Equal(t, []string{fingerprint}, listedTwice.checkOf(t, "chain-id", "", "").URLs)
}

// The boot writes the event once per listener, through CreateSmartRouterEndpoint, also when a
// provider's verification runs out of time: that provider is refused for the deadline.
func TestVerificationEnd_BootWritesOneEventWhenAProviderTimesOut(t *testing.T) {
	shortenVerifyDeadlines(t, time.Second)
	up := newFakeUpstreams(t)
	read := captureVerificationEnd(t)

	good := namedProvider("node-good", commonlib.NodeUrl{Url: up.httpURL("/boot/" + upArchive)})
	hanging := namedProvider("node-hang", commonlib.NodeUrl{Url: up.httpURL("/boot/" + upHang)})
	backup := namedProvider("node-backup", commonlib.NodeUrl{Url: up.httpURL("/boot-backup/" + upArchive)})
	bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{good, hanging}, []*routersession.RPCStaticProviderEndpoint{backup}, nil)

	lines := read()
	require.Len(t, lines, 1, "one event for the listener's boot")
	event := decodeVerificationEnd(t, lines[0])
	require.Equal(t, "primary", event.ServingTier)
	require.Equal(t, 2, event.PrimaryConfigured)
	require.Equal(t, 1, event.PrimaryAdmitted)
	require.Equal(t, 1, event.BackupAdmitted)
	require.Equal(t, "backup", event.providerOf(t, "node-backup").Tier)
	timedOut := event.providerOf(t, "node-hang")
	require.Equal(t, "primary", timedOut.Tier)
	require.Equal(t, "refused", timedOut.Verdict)
	require.Equal(t, "deadline", *timedOut.Reason)
}

// captureAtInfo runs the router at --log-level info for the rest of the test, and returns a reader
// for everything stderr's sink took since.
func captureAtInfo(t *testing.T) func() string {
	t.Helper()
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	sink := &lockedBuffer{}
	t.Cleanup(utils.SetStdLogger(zerolog.New(sink).Level(zerolog.InfoLevel)))
	return sink.String
}

// At --log-level info a listener's startup verification writes verification_end, and not the run's
// own narrative lines it carries: the pass's start and each admitted provider are debug. The refusal
// line stays at WARN, for the automation step that greps it.
func TestVerificationEnd_AtInfoTheEventReplacesTheRunNarrative(t *testing.T) {
	up := newFakeUpstreams(t)
	read := captureAtInfo(t)

	good := namedProvider("node-good", commonlib.NodeUrl{Url: up.httpURL("/good/" + upArchive)})
	wrongChain := namedProvider("node-wrong-chain", commonlib.NodeUrl{Url: up.httpURL("/wrong/" + upWrongChain)})
	backup := namedProvider("node-backup", commonlib.NodeUrl{Url: up.httpURL("/backup/" + upArchive)})
	failedStatic, _, _, _ := verifyProvidersAtStartup(t.Context(),
		[]*routersession.RPCStaticProviderEndpoint{good, wrongChain}, []*routersession.RPCStaticProviderEndpoint{backup},
		&routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}, liveParser(t, "ETH1", true), nil)
	require.Contains(t, failedStatic, wrongChain)

	logs := read()
	require.Equal(t, 1, strings.Count(logs, `"event":"verification_end"`))
	require.Contains(t, logs, "provider validation failed — excluding from provider list")
	require.NotContains(t, logs, "Validating providers")
	require.NotContains(t, logs, "Provider validated successfully")
}
