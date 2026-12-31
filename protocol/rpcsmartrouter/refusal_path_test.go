package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

func replyOf(data []byte) *pairingtypes.RelayReply { return &pairingtypes.RelayReply{Data: data} }

// MAG-6269: the refusal path's state machine (rulebook Part I R-I, "Way in 2 - refusals"), driven
// with a fake prober, a fake clock and a recorder of what it publishes. The real router drives it in
// refusal_path_e2e_test.go.

// refusalCount is one smartrouter_provider_access_refused_total increment.
type refusalCount struct{ provider, url, source, status string }

// fakeRefusalMetrics records what the refusal path publishes.
type fakeRefusalMetrics struct {
	mu       sync.Mutex
	refused  []refusalCount
	episodes map[string]bool // "provider/key_owner/state" while the series exists
	// escalations counts each time an escalated series came into being: once per provider-episode.
	escalations int
}

func newFakeRefusalMetrics() *fakeRefusalMetrics {
	return &fakeRefusalMetrics{episodes: map[string]bool{}}
}

func (f *fakeRefusalMetrics) RecordProviderAccessRefused(_, _, provider, endpointURL, source, statusText string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refused = append(f.refused, refusalCount{provider, endpointURL, source, statusText})
}

func (f *fakeRefusalMetrics) SetProviderRefusalEpisode(_, _, provider, keyOwner string, open, escalated bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for state, on := range map[string]bool{"open": open, "escalated": escalated && open} {
		key := provider + "/" + keyOwner + "/" + state
		if on {
			if state == "escalated" && !f.episodes[key] {
				f.escalations++
			}
			f.episodes[key] = true
		} else {
			delete(f.episodes, key)
		}
	}
}

// series is the episode series that exist, sorted.
func (f *fakeRefusalMetrics) series() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.episodes))
	for key := range f.episodes {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// counted is how many refusals were counted under source.
func (f *fakeRefusalMetrics) counted(source string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, r := range f.refused {
		if r.source == source {
			n++
		}
	}
	return n
}

// fakeProber answers each probe with answer, after release is closed when it is set.
type fakeProber struct {
	calls   atomic.Int32
	release chan struct{}
	answer  func() error
}

func (p *fakeProber) probe(ctx context.Context, _ *routersession.Endpoint, _ routersession.DirectRPCConnection) error {
	p.calls.Add(1)
	if p.release != nil {
		select {
		case <-p.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return p.answer()
}

// refusalTestEndpoint is a url in rotation with a connection the probe can be handed.
func refusalTestEndpoint(t *testing.T, url string) (*routersession.Endpoint, routersession.DirectRPCConnection) {
	t.Helper()
	conn, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: url}, 1, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &routersession.Endpoint{NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn}}, conn
}

// fakeClock is a clock a test moves.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestRefusalPath(m *fakeRefusalMetrics, p *fakeProber, endpoints func() []*routersession.EndpointWithDirectConnection) (*refusalPath, *fakeClock) {
	rp := newRefusalPath("ETH1", spectypes.APIInterfaceJsonRPC, m, nil, endpoints, 0)
	if p != nil {
		rp.probe = p.probe
	}
	clock := &fakeClock{now: time.Unix(1_800_000_000, 0)}
	rp.now = clock.Now
	return rp, clock
}

func clientRefusal(provider string, endpoint *routersession.Endpoint, conn routersession.DirectRPCConnection, statusCode int) refusal {
	return refusal{
		provider: provider, keyOwner: routersession.KeyOwnerMagma, endpoint: endpoint, conn: conn,
		source: refusalSourceClient, status: statusCode, method: "eth_getBalance", body: []byte(`{"message":"API key has been disabled"}`),
		ctx: context.Background(),
	}
}

var refused403 = func() error {
	return &routersession.HTTPStatusError{StatusCode: http.StatusForbidden, Body: []byte(`{"message":"API key has been disabled"}`)}
}

// "Given 100 client requests hit A's 401 within one second, Then at most one probe is in flight at a
// time." And once it is answered, the next client refusal after the probe backoff sends the next
// probe.
func TestRefusalPath_OneProbeInFlightPerURL_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	p := &fakeProber{release: make(chan struct{}), answer: func() error { return nil }}
	rp, clock := newTestRefusalPath(m, p, nil)
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example/v1/secret-key")

	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rp.observe(clientRefusal("A", endpoint, conn, http.StatusUnauthorized))
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), p.calls.Load(), "one probe in flight, never one per request")
	close(p.release)
	rp.probes.Wait()

	require.Equal(t, 100, m.counted(refusalSourceClient), "every refusal is counted")
	require.True(t, endpoint.IsEnabled(), "an answered probe keeps the url in rotation")
	require.Equal(t, []string{"A/magma/open"}, m.series(), "one episode, open, not escalated")

	rp.observe(clientRefusal("A", endpoint, conn, http.StatusUnauthorized))
	rp.probes.Wait()
	require.Equal(t, int32(1), p.calls.Load(), "inside the probe backoff a client refusal sends no probe")
	clock.Advance(refusalProbeBackoffFirst)
	rp.observe(clientRefusal("A", endpoint, conn, http.StatusUnauthorized))
	rp.probes.Wait()
	require.Equal(t, int32(2), p.calls.Load(), "while in rotation the next probe follows the next client refusal after the backoff")
}

// "Probe it on the probe backoff" (rulebook Part I R-I): after a probe of a url, the next one a
// client's or a subscription's refusal sends waits 30 s, then twice the last wait, up to 30 min,
// however many refusals arrive meanwhile. A refused poll is the probe's own read refused, and probes
// at once. The backoff ends with the episode.
func TestRefusalPath_ProbesOnTheBackoff_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	p := &fakeProber{answer: func() error { return nil }}
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
	listed := []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerMagma}}
	rp, clock := newTestRefusalPath(m, p, func() []*routersession.EndpointWithDirectConnection { return listed })
	refuse := func(source string) {
		r := clientRefusal("A", endpoint, conn, http.StatusForbidden)
		r.source = source
		rp.observe(r)
		rp.probes.Wait()
	}

	refuse(refusalSourceClient)
	require.Equal(t, int32(1), p.calls.Load(), "the first refusal probes at once")
	clock.Advance(refusalProbeBackoffFirst - time.Second)
	refuse(refusalSourceClient)
	refuse(refusalSourceSubscription)
	require.Equal(t, int32(1), p.calls.Load(), "inside the first 30 s neither a client's nor a subscription's refusal probes")
	clock.Advance(time.Second)
	refuse(refusalSourceClient)
	require.Equal(t, int32(2), p.calls.Load(), "after 30 s the next refusal probes")
	clock.Advance(2*refusalProbeBackoffFirst - time.Second)
	refuse(refusalSourceClient)
	require.Equal(t, int32(2), p.calls.Load(), "the next wait is twice the last")
	clock.Advance(time.Second)
	refuse(refusalSourceClient)
	require.Equal(t, int32(3), p.calls.Load())

	refuse(refusalSourcePoll)
	require.Equal(t, int32(4), p.calls.Load(), "a refused poll probes at once, backoff or not")

	for range 10 {
		clock.Advance(refusalProbeBackoffMax)
		refuse(refusalSourceClient)
	}
	require.Equal(t, int32(14), p.calls.Load(), "no wait is longer than 30 min")
	clock.Advance(refusalProbeBackoffMax - time.Second)
	refuse(refusalSourceClient)
	require.Equal(t, int32(14), p.calls.Load(), "and the wait stays at 30 min")

	rp.observePoll(endpoint.NetworkAddress, nil)
	clock.Advance(common.DefaultRefusalEpisodeQuietWindow)
	rp.expire()
	require.Empty(t, m.series(), "the episode ends")
	refuse(refusalSourceClient)
	require.Equal(t, int32(15), p.calls.Load(), "a new episode's first refusal probes at once: the backoff ended with the old one")
}

// "Given A answers 403 ... on a client request, Then ... A is probed at once; when the probe gets
// 403, that URL of A leaves rotation, the alert escalates." A refusal on the ejected url sends no
// probe and leaves the url as it is.
func TestRefusalPath_RefusedProbeEjectsAndEscalates_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	p := &fakeProber{answer: refused403}
	rp, _ := newTestRefusalPath(m, p, nil)
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example/v1/secret-key")

	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	rp.probes.Wait()

	snapshot := endpoint.HealthSnapshot()
	require.False(t, snapshot.Enabled, "a refused probe ejects the url")
	require.Equal(t, routersession.EndpointDisableAccessRefused, snapshot.DisableReason)
	require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series())
	require.Equal(t, 1, m.counted(refusalSourceClient))
	require.Equal(t, 1, m.counted(refusalSourceProbe), "the probe's refusal is counted under source probe")

	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	rp.probes.Wait()
	require.Equal(t, int32(1), p.calls.Load(), "a url out of rotation is not probed: its polls are its way back")
	require.Equal(t, 2, m.counted(refusalSourceClient))
	require.Equal(t, snapshot.DisabledAt, endpoint.HealthSnapshot().DisabledAt, "a refusal on an ejected url changes nothing on it")
}

// A probe that gets anything but an answer or a refusal changes nothing (rulebook Part I R-I).
func TestRefusalPath_AProbeNeitherAnsweredNorRefusedChangesNothing_MAG6269(t *testing.T) {
	for name, answer := range map[string]func() error{
		"500":      func() error { return &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError} },
		"429":      func() error { return &routersession.HTTPStatusError{StatusCode: http.StatusTooManyRequests} },
		"bare 404": func() error { return &routersession.HTTPStatusError{StatusCode: http.StatusNotFound} },
		"timeout":  func() error { return context.DeadlineExceeded },
	} {
		t.Run(name, func(t *testing.T) {
			m := newFakeRefusalMetrics()
			rp, _ := newTestRefusalPath(m, &fakeProber{answer: answer}, nil)
			endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
			rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
			rp.probes.Wait()
			require.True(t, endpoint.IsEnabled())
			require.Equal(t, []string{"A/magma/open"}, m.series(), "the episode stays open and does not escalate")
			require.Zero(t, m.counted(refusalSourceProbe))
		})
	}
}

// A refused url's way back is the fault ejection's: healthy polls after the ejection, then the
// probation a probe re-enable starts. Its polls are refused for as long as the key is, so until then
// they earn nothing.
func TestRefusalPath_TheWayBackIsHealthyPollsThenProbation_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	rp, _ := newTestRefusalPath(m, &fakeProber{answer: refused403}, nil)
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	rp.probes.Wait()
	require.False(t, endpoint.IsEnabled())

	ejectedAt := endpoint.HealthSnapshot().DisabledAt
	require.False(t, endpoint.RecordProbeVerdict(ejectedAt.Add(time.Second), false, 3), "a refused poll earns nothing")
	reenabled := false
	for i := 1; i <= 3 && !reenabled; i++ {
		reenabled = endpoint.RecordProbeVerdict(ejectedAt.Add(time.Duration(i+1)*time.Second), true, 3)
	}
	require.True(t, reenabled, "three healthy polls after the ejection bring the url back")
	require.True(t, endpoint.IsEnabled())
	require.Empty(t, endpoint.HealthSnapshot().DisableReason)
	if routersession.BenchAfter() > 3 {
		require.Equal(t, routersession.BenchAfter()-3, endpoint.ConnectionRefusals, "back on a 3-failure probation")
	}
}

// An episode ends (rulebook Part I R-I) "when every refused URL's probe has been answered and no
// refusal from the provider arrived for 10 min (a setting); or when every refused URL is ejected for
// faults, removed by a check, or deleted from the configuration"; not before, and not on a mix of the
// two.
func TestRefusalPath_EpisodeEnds_MAG6269(t *testing.T) {
	window := common.DefaultRefusalEpisodeQuietWindow

	t.Run("answered and quiet for the window", func(t *testing.T) {
		m := newFakeRefusalMetrics()
		rp, clock := newTestRefusalPath(m, &fakeProber{answer: refused403}, nil)
		endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
		rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
		rp.probes.Wait()

		clock.Advance(window)
		rp.expire()
		require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series(), "a refused url that has not answered keeps the episode open")

		rp.observePoll(endpoint.NetworkAddress, nil)
		rp.expire()
		require.Empty(t, m.series(), "the url answered a poll and no refusal arrived for the window: the episode ends")
	})

	t.Run("poll answers", func(t *testing.T) {
		m := newFakeRefusalMetrics()
		endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
		listed := []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerCustomer}}
		rp, clock := newTestRefusalPath(m, &fakeProber{answer: refused403}, func() []*routersession.EndpointWithDirectConnection { return listed })

		rp.observePoll(endpoint.NetworkAddress, &routersession.HTTPStatusError{StatusCode: http.StatusUnauthorized})
		rp.probes.Wait()
		require.Equal(t, 1, m.counted(refusalSourcePoll))
		require.Equal(t, []string{"A/customer/escalated", "A/customer/open"}, m.series(), "a refused poll opens the episode and probes the url, with its provider's key-owner")

		clock.Advance(window - time.Second)
		rp.observePoll(endpoint.NetworkAddress, nil)
		rp.expire()
		require.NotEmpty(t, m.series(), "answered, but a refusal arrived within the window")

		clock.Advance(time.Second)
		rp.expire()
		require.Empty(t, m.series(), "answered and quiet for the window: the episode ends")
	})

	for name, reason := range map[string]routersession.EndpointDisableReason{
		"ejected for node errors": routersession.EndpointDisableNodeError,
		"ejected as unreachable":  routersession.EndpointDisableUnreachable,
	} {
		t.Run(name+", at once", func(t *testing.T) {
			m := newFakeRefusalMetrics()
			endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
			rp, _ := newTestRefusalPath(m, nil, nil)
			rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
			disableForTest(t, endpoint, reason)
			rp.expire()
			require.Empty(t, m.series(), "every refused url is out another way: the episode ends without the quiet window")
		})
	}

	// A check that refuses a url takes it out of the configuration (the next case); one that cannot
	// decide holds it out with verification-inconclusive.
	t.Run("held out by a check, at once", func(t *testing.T) {
		m := newFakeRefusalMetrics()
		endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
		rp, _ := newTestRefusalPath(m, nil, nil)
		rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
		require.True(t, endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0))
		rp.expire()
		require.Empty(t, m.series())
	})

	// A held url is still probed and lent as a route's last url, and a check holds a url for a 5xx or
	// a timeout (MAG-6424): one whose probe was refused is out for the refusal itself, held or not,
	// and keeps the episode open. It used to end the episode at the next cycle while the url refused.
	t.Run("held and ejected for the refusal: stays open", func(t *testing.T) {
		m := newFakeRefusalMetrics()
		rp, clock := newTestRefusalPath(m, &fakeProber{answer: refused403}, nil)
		endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
		require.True(t, endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0))
		rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
		rp.probes.Wait()
		snapshot := endpoint.HealthSnapshot()
		require.False(t, snapshot.Enabled)
		require.Equal(t, routersession.EndpointDisableAccessRefused, snapshot.DisableReason)

		rp.expire()
		require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series(), "the held url is out for its refusal")
		clock.Advance(window)
		rp.expire()
		require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series(), "it has not answered")
	})

	t.Run("gone from the configuration, at once", func(t *testing.T) {
		m := newFakeRefusalMetrics()
		endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
		rp, _ := newTestRefusalPath(m, nil, func() []*routersession.EndpointWithDirectConnection { return nil })
		rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
		rp.expire()
		require.Empty(t, m.series())
	})

	t.Run("one answered, one ejected for faults: stays open", func(t *testing.T) {
		m := newFakeRefusalMetrics()
		rp, clock := newTestRefusalPath(m, &fakeProber{answer: func() error { return nil }}, nil)
		answered, answeredConn := refusalTestEndpoint(t, "https://node-a1.example")
		faulted, faultedConn := refusalTestEndpoint(t, "https://node-a2.example")
		rp.observe(clientRefusal("A", answered, answeredConn, http.StatusForbidden))
		rp.observe(clientRefusal("A", faulted, faultedConn, http.StatusForbidden))
		rp.probes.Wait()
		rp.mu.Lock()
		rp.episodes["A"].urls[faulted.NetworkAddress].answered = false
		rp.mu.Unlock()
		disableForTest(t, faulted, routersession.EndpointDisableNodeError)

		clock.Advance(window)
		rp.expire()
		require.Equal(t, []string{"A/magma/open"}, m.series(), "neither way holds for every url: one answered, the other ejected for faults")

		rp.observePoll(faulted.NetworkAddress, nil)
		rp.expire()
		require.Empty(t, m.series(), "the faulted url answered a poll once it came back: the episode ends")
	})
}

// A re-verification that rebuilds a provider (its admitted services changed) gives every url of it a
// new Endpoint. A url the provider refused is still in the pairing then, under its new endpoint: it
// is not gone from the pairing, so the episode stays open and follows the new endpoint.
func TestRefusalPath_APairingRebuildKeepsTheEpisodeOpen_MAG6269(t *testing.T) {
	const url = "https://node-a.example"
	m := newFakeRefusalMetrics()
	before, beforeConn := refusalTestEndpoint(t, url)
	var mu sync.Mutex
	listed := []*routersession.EndpointWithDirectConnection{{Endpoint: before, DirectConnection: beforeConn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerMagma}}
	endpoints := func() []*routersession.EndpointWithDirectConnection {
		mu.Lock()
		defer mu.Unlock()
		return listed
	}
	p := &fakeProber{answer: refused403}
	rp, clock := newTestRefusalPath(m, p, endpoints)
	rp.observe(clientRefusal("A", before, beforeConn, http.StatusForbidden))
	rp.probes.Wait()
	require.False(t, before.IsEnabled(), "the refused probe ejects the url")
	require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series())

	// The rebuild: the same provider and url, a new Endpoint, in rotation again.
	after, afterConn := refusalTestEndpoint(t, url)
	mu.Lock()
	listed = []*routersession.EndpointWithDirectConnection{{Endpoint: after, DirectConnection: afterConn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerMagma}}
	mu.Unlock()
	rp.expire()
	require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series(), "the url is still in the pairing, and still refusing: the episode stays open")
	rp.mu.Lock()
	require.Same(t, after, rp.episodes["A"].urls[url].endpoint, "the episode holds the url by its endpoint in the pairing")
	rp.mu.Unlock()

	// It ends as any episode does: the url answers, and no refusal arrives for the window.
	rp.observePoll(url, nil)
	clock.Advance(common.DefaultRefusalEpisodeQuietWindow)
	rp.expire()
	require.Empty(t, m.series())
}

// A url the listener does not track by design (its served collections declare no latest-block read,
// or its methods list leaves the read out) has no polls, so a refused probe would leave it out with
// nothing to bring it back. It is not probed: a refusal on it still counts and opens the episode,
// and with nothing that can answer it, the quiet window alone ends the episode.
func TestRefusalPath_AURLNotTrackedByDesign_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
	listed := []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerMagma}}
	p := &fakeProber{answer: refused403}
	rp, clock := newTestRefusalPath(m, p, func() []*routersession.EndpointWithDirectConnection { return listed })
	rp.setUntrackedByDesign(func(url string) bool { return url == endpoint.NetworkAddress })

	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	rp.probes.Wait()
	require.Zero(t, p.calls.Load(), "the url is not probed")
	require.True(t, endpoint.IsEnabled(), "and stays in rotation")
	require.Equal(t, []string{"A/magma/open"}, m.series(), "the refusal opens the episode")

	clock.Advance(common.DefaultRefusalEpisodeQuietWindow - time.Second)
	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	clock.Advance(common.DefaultRefusalEpisodeQuietWindow - time.Second)
	rp.expire()
	require.Equal(t, []string{"A/magma/open"}, m.series(), "a refusal inside the window keeps it open")
	clock.Advance(time.Second)
	rp.expire()
	require.Empty(t, m.series(), "no refusal for the quiet window: the episode ends")
}

// A probe in flight ends with the listener's context: a stopped listener leaves no probe running for
// up to the probe timeout, and the probe it ended changes nothing.
func TestRefusalPath_AProbeEndsWithTheListener_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	p := &fakeProber{release: make(chan struct{}), answer: refused403}
	rp, _ := newTestRefusalPath(m, p, nil)
	listenerCtx, stop := context.WithCancel(context.Background())
	rp.listenerCtx = listenerCtx
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	require.Eventually(t, func() bool { return p.calls.Load() == 1 }, 5*time.Second, time.Millisecond, "the probe is in flight")

	stop()
	ended := make(chan struct{})
	go func() {
		rp.probes.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("the probe outlived the listener")
	}
	require.True(t, endpoint.IsEnabled(), "an ended probe takes nothing out")
	require.Equal(t, []string{"A/magma/open"}, m.series(), "and does not escalate")
}

// The quiet window is --refusal-episode-quiet-window: a set window is honoured, 0 or less is the 10m
// default.
func TestRefusalPath_QuietWindowSetting_MAG6269(t *testing.T) {
	require.Equal(t, 10*time.Minute, common.DefaultRefusalEpisodeQuietWindow, "the rulebook's Settings row")
	require.Equal(t, common.DefaultRefusalEpisodeQuietWindow, refusalEpisodeQuietWindow(0))
	require.Equal(t, common.DefaultRefusalEpisodeQuietWindow, refusalEpisodeQuietWindow(-time.Second))

	m := newFakeRefusalMetrics()
	rp := newRefusalPath("ETH1", spectypes.APIInterfaceJsonRPC, m, (&fakeProber{answer: func() error { return nil }}).probe, nil, 2*time.Minute)
	clock := &fakeClock{now: time.Unix(1_800_000_000, 0)}
	rp.now = clock.Now
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
	rp.observe(clientRefusal("A", endpoint, conn, http.StatusForbidden))
	rp.probes.Wait()

	clock.Advance(2*time.Minute - time.Second)
	rp.expire()
	require.Equal(t, []string{"A/magma/open"}, m.series(), "answered, inside the 2m window")
	clock.Advance(time.Second)
	rp.expire()
	require.Empty(t, m.series(), "answered and quiet for the set 2m window, well short of the default 10m")
}

// "Escalation happens once per provider-episode, when any probe is refused": a second refused probe
// in the same episode does not escalate again; a new episode after the old one ended does.
func TestRefusalPath_EscalatesOncePerEpisode_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	refuse := true
	var mu sync.Mutex
	p := &fakeProber{answer: func() error {
		mu.Lock()
		defer mu.Unlock()
		if refuse {
			return refused403()
		}
		return nil
	}}
	rp, clock := newTestRefusalPath(m, p, nil)
	first, firstConn := refusalTestEndpoint(t, "https://node-a1.example")
	second, secondConn := refusalTestEndpoint(t, "https://node-a2.example")
	rp.observe(clientRefusal("A", first, firstConn, http.StatusUnauthorized))
	rp.probes.Wait()
	rp.observe(clientRefusal("A", second, secondConn, http.StatusUnauthorized))
	rp.probes.Wait()
	require.Equal(t, int32(2), p.calls.Load())
	require.Equal(t, 1, m.escalations, "two refused probes, one escalation")

	rp.observePoll(first.NetworkAddress, nil)
	rp.observePoll(second.NetworkAddress, nil)
	clock.Advance(common.DefaultRefusalEpisodeQuietWindow)
	rp.expire()
	require.Empty(t, m.series())

	// Both urls are still out (their polls answered but have not yet earned them back), so the next
	// episode's refused probe is a third url's.
	third, thirdConn := refusalTestEndpoint(t, "https://node-a3.example")
	rp.observe(clientRefusal("A", third, thirdConn, http.StatusUnauthorized))
	rp.probes.Wait()
	require.Equal(t, 2, m.escalations, "a new episode escalates again")
}

// "Given two URLs of one provider share a disabled key and both answer 401, Then one alert names both
// URLs; the second refusal joins the open alert; each URL is probed and ejected on its own."
func TestRefusalPath_OneEpisodePerProvider_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	p := &fakeProber{answer: refused403}
	rp, _ := newTestRefusalPath(m, p, nil)
	first, firstConn := refusalTestEndpoint(t, "https://node-a1.example")
	second, secondConn := refusalTestEndpoint(t, "https://node-a2.example")
	rp.observe(clientRefusal("A", first, firstConn, http.StatusUnauthorized))
	rp.observe(clientRefusal("A", second, secondConn, http.StatusUnauthorized))
	rp.probes.Wait()

	require.Equal(t, int32(2), p.calls.Load(), "each url is probed")
	require.False(t, first.IsEnabled())
	require.False(t, second.IsEnabled())
	require.Equal(t, []string{"A/magma/escalated", "A/magma/open"}, m.series(), "one episode for the provider")
	rp.mu.Lock()
	require.Len(t, rp.episodes["A"].urls, 2, "the episode holds both urls")
	rp.mu.Unlock()
}

// A configuration reload that changes the provider's key-owner moves its episode series.
func TestRefusalPath_KeyOwnerChangeMovesTheSeries_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	rp, _ := newTestRefusalPath(m, nil, nil)
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example")
	r := clientRefusal("A", endpoint, conn, http.StatusForbidden)
	rp.observe(r)
	r.keyOwner = ""
	rp.observe(r)
	require.Equal(t, []string{"A/unknown/open"}, m.series(), "an empty key-owner is unknown, and the old series is gone")
}

// The access_refused line: written at INFO for every refusal, with the catalog's fields; the url only
// as its fingerprint, reply_head masked, cut and escaped; method on a client's refusal only.
func TestRefusalPath_AccessRefusedEvent_MAG6269(t *testing.T) {
	event, err := AccessRefusedCatalogEvent()
	require.NoError(t, err)
	captured := captureLogs(t)

	m := newFakeRefusalMetrics()
	rp, _ := newTestRefusalPath(m, &fakeProber{answer: refused403}, nil)
	endpoint, conn := refusalTestEndpoint(t, "https://node-a.example/v1/0123456789abcdef")
	r := clientRefusal("A", endpoint, conn, http.StatusForbidden)
	r.body = []byte("denied for node-a.example\n\x1b[31m" + strings.Repeat("é", 400))
	rp.observe(r)
	rp.probes.Wait()

	var lines []map[string]any
	for _, line := range captured.all() {
		var fields map[string]any
		if json.Unmarshal([]byte(line), &fields) != nil || fields["event"] != EventAccessRefused.Name {
			continue
		}
		require.NoError(t, telemetrycatalog.MatchLine(event, []byte(line)), line)
		require.NotContains(t, line, "0123456789abcdef", "never the url's path")
		require.NotContains(t, line, "node-a.example", "never the node's host")
		lines = append(lines, fields)
	}
	require.Len(t, lines, 2, "one line per refusal: the client's and the probe's")
	client, probe := lines[0], lines[1]
	require.Equal(t, "info", client["level"])
	require.Equal(t, "client", client["source"])
	require.Equal(t, false, client["probe"], "probe is a JSON boolean (R-I Metric: \"probe (bool)\")")
	require.Equal(t, "eth_getBalance", client["method"])
	require.Equal(t, "magma", client["key_owner"])
	require.Equal(t, "403", client["status"])
	head, ok := client["reply_head"].(string)
	require.True(t, ok, "reply_head is a string")
	require.True(t, strings.HasPrefix(head, `denied for [address]\n\x1b[31m`), head)
	// Cut to 512 bytes, then escaped: "\n" grows by one byte and "\x1b" by three.
	require.LessOrEqual(t, len(head), refusalReplyHeadBytes+1+3, "cut to 512 bytes before escaping")
	require.Equal(t, "probe", probe["source"])
	require.Equal(t, true, probe["probe"])
	require.NotContains(t, probe, "method", "the router's own request names no method")
}

// refusalIn reads a refusal by status only, on every interface (rulebook Part I §1, C6).
func TestRefusalIn_ByStatusOnEveryInterface_MAG6269(t *testing.T) {
	grpcBody := func(code uint32, message string) []byte {
		data, err := json.Marshal(routersession.GRPCNodeErrorResponse{ErrorCode: code, ErrorMessage: message})
		require.NoError(t, err)
		return data
	}
	gatewayText := "unexpected HTTP status code received from server: 403 (Forbidden); transport: received unexpected content-type \"text/html\""
	cases := []struct {
		name   string
		result *common.RelayResult
		err    error
		grpc   bool
		status int
		want   bool
	}{
		{"HTTP 401 error", nil, &routersession.HTTPStatusError{StatusCode: 401}, false, 401, true},
		{"HTTP 402 wrapped", nil, fmt.Errorf("relay: %w", &routersession.HTTPStatusError{StatusCode: 402}), false, 402, true},
		{"HTTP 403 result", &common.RelayResult{StatusCode: 403, IsNodeError: true}, nil, false, 403, true},
		{"HTTP 403 whose body reads as an answer", &common.RelayResult{StatusCode: 403, Reply: nil}, nil, false, 403, true},
		{"HTTP 404 is no refusal", nil, &routersession.HTTPStatusError{StatusCode: 404}, false, 0, false},
		{"HTTP 429 is no refusal", &common.RelayResult{StatusCode: 429, IsNodeError: true}, nil, false, 0, false},
		{"HTTP 200", &common.RelayResult{StatusCode: 200}, nil, false, 0, false},
		{"gRPC PERMISSION_DENIED reply", &common.RelayResult{StatusCode: 7, IsNodeError: true}, nil, true, 7, true},
		{"gRPC UNAUTHENTICATED status error", nil, &routersession.GRPCStatusError{Code: 16, Message: "bad key"}, true, 16, true},
		{"gRPC status from grpc-go", nil, status.Error(codes.PermissionDenied, "denied"), true, 7, true},
		{"gRPC UNAVAILABLE with no message", &common.RelayResult{StatusCode: 14, IsNodeError: true}, nil, true, 0, false},
		{"gRPC NOT_FOUND", &common.RelayResult{StatusCode: 5, IsNodeError: true}, nil, true, 0, false},
		{"gRPC 403 on a status code that is not a node error", &common.RelayResult{StatusCode: 403}, nil, true, 0, false},
		{"cancelled", nil, context.Canceled, false, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			statusCode, _, refused := refusalIn(tc.result, tc.err, tc.grpc)
			require.Equal(t, tc.want, refused)
			require.Equal(t, tc.status, statusCode)
		})
	}

	// "Given A answers gRPC UNAVAILABLE (14) whose message is grpc-go's own "unexpected HTTP status code
	// received from server: 403", Then it is classified by the 403", in the reply and in the error.
	result := &common.RelayResult{StatusCode: 14, IsNodeError: true, Reply: replyOf(grpcBody(14, gatewayText))}
	statusCode, body, refused := refusalIn(result, nil, true)
	require.True(t, refused)
	require.Equal(t, 403, statusCode)
	require.Equal(t, gatewayText, string(body), "the event carries the message")
	statusCode, _, refused = refusalIn(nil, &routersession.GRPCStatusError{Code: 14, Message: gatewayText}, true)
	require.True(t, refused)
	require.Equal(t, 403, statusCode)
	_, _, refused = refusalIn(nil, errors.New(gatewayText), true)
	require.False(t, refused, "a bare error with no status is not read for words")
}

// The event's method is relay_end's name for the request, cut to 64 bytes and escaped.
func TestRefusalMethod_CutAndEscaped_MAG6269(t *testing.T) {
	require.Equal(t, "eth_call", refusalMethod("eth_call", false))
	require.Equal(t, "cosmos/bank/v1beta1/balances", refusalMethod("/cosmos/bank/v1beta1/balances", false))
	long := refusalMethod(strings.Repeat("a", 100)+"\n", false)
	require.Len(t, long, refusalMethodBytes)
	require.Equal(t, `bad\nname`, refusalMethod("bad\nname", false))
}
