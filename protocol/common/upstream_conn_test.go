package common

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// connReports records what an observer is told.
type connReports struct {
	mu     sync.Mutex
	counts map[string]int
	took   map[UpstreamConnStage]time.Duration
}

func newConnReports() *connReports {
	return &connReports{counts: map[string]int{}, took: map[UpstreamConnStage]time.Duration{}}
}

func (r *connReports) add(what string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[what]++
}

func (r *connReports) StageDone(stage UpstreamConnStage, took time.Duration) {
	r.add(string(stage) + " done")
	r.mu.Lock()
	defer r.mu.Unlock()
	r.took[stage] = took
}
func (r *connReports) StageFailed(stage UpstreamConnStage) { r.add(string(stage) + " failed") }
func (r *connReports) Opened()                             { r.add("opened") }
func (r *connReports) RequestSent(reused bool) {
	if reused {
		r.add("reused")
		return
	}
	r.add("new")
}

func (r *connReports) all() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int, len(r.counts))
	for what, n := range r.counts {
		out[what] = n
	}
	return out
}

func getTraced(t *testing.T, ctx context.Context, client *http.Client, url string, reports *connReports, secure bool) error {
	t.Helper()
	req, err := http.NewRequestWithContext(WithHTTPConnTrace(ctx, reports, secure), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func okNode(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }

// The second request rides the connection the first one opened, over HTTP/1.1, TLS and HTTP/2 alike.
func TestHTTPConnTrace_OpensOnceAndReuses(t *testing.T) {
	for _, tc := range []struct {
		name        string
		secure, h2  bool
		wantFurther map[string]int
	}{
		{"http", false, false, map[string]int{}},
		{"https", true, false, map[string]int{"tls done": 1}},
		{"https over HTTP/2", true, true, map[string]int{"tls done": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(okNode))
			server.EnableHTTP2 = tc.h2
			transport := OptimizedHttpTransport()
			if tc.secure {
				server.StartTLS()
				transport.TLSClientConfig.RootCAs = x509.NewCertPool()
				transport.TLSClientConfig.RootCAs.AddCert(server.Certificate())
			} else {
				server.Start()
			}
			t.Cleanup(server.Close)
			t.Cleanup(transport.CloseIdleConnections)

			reports := newConnReports()
			client := &http.Client{Transport: transport}
			require.NoError(t, getTraced(t, t.Context(), client, server.URL, reports, tc.secure))
			require.NoError(t, getTraced(t, t.Context(), client, server.URL, reports, tc.secure))

			want := map[string]int{"dial done": 1, "opened": 1, "new": 1, "reused": 1}
			for what, n := range tc.wantFurther {
				want[what] = n
			}
			require.Equal(t, want, reports.all())
		})
	}
}

func TestHTTPConnTrace_Failures(t *testing.T) {
	t.Run("a refused connect", func(t *testing.T) {
		closed := httptest.NewServer(http.HandlerFunc(okNode))
		closed.Close()
		reports := newConnReports()
		require.Error(t, getTraced(t, t.Context(), &http.Client{Transport: OptimizedHttpTransport()}, closed.URL, reports, false))
		require.Equal(t, map[string]int{"dial failed": 1}, reports.all())
	})
	t.Run("a certificate the router does not trust", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(okNode))
		t.Cleanup(server.Close)
		reports := newConnReports()
		require.Error(t, getTraced(t, t.Context(), &http.Client{Transport: OptimizedHttpTransport()}, server.URL, reports, true))
		require.Equal(t, map[string]int{"dial done": 1, "tls failed": 1}, reports.all())
	})
}

// net/http finishes a dial its request gave up on, and keeps the connection for the next request. It
// reports after the request has ended, as a connection that opened.
func TestHTTPConnTrace_DialOutlivesItsRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(okNode))
	t.Cleanup(server.Close)
	dialing, release := make(chan struct{}), make(chan struct{})
	var dials atomic.Int64
	transport := OptimizedHttpTransport()
	transport.DialContext = ObservedDial(func(ctx context.Context, network, address string) (net.Conn, error) {
		if dials.Add(1) > 1 {
			return nil, errors.New("this test opens one connection")
		}
		close(dialing)
		<-release
		return (&net.Dialer{}).DialContext(ctx, network, address)
	})
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}

	reports := newConnReports()
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-dialing; cancel() }()
	require.ErrorIs(t, getTraced(t, ctx, client, server.URL, reports, false), context.Canceled)
	require.Empty(t, reports.all(), "a request that went away is no failure to connect")

	close(release)
	require.Eventually(t, func() bool { return reports.all()["opened"] == 1 }, 5*time.Second, time.Millisecond)
	// The connection reaches the idle pool right after it opened. A request sent before that dials
	// again and fails.
	require.Eventually(t, func() bool {
		return getTraced(t, t.Context(), client, server.URL, reports, false) == nil && reports.all()["reused"] > 0
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, 1, reports.all()["opened"])
}

// Requests in parallel share their observer. Run with -race.
func TestHTTPConnTrace_Parallel(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(okNode))
	t.Cleanup(server.Close)
	transport := OptimizedHttpTransport()
	transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	transport.TLSClientConfig.RootCAs.AddCert(server.Certificate())
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}

	const requests = 64
	reports := newConnReports()
	errs := make(chan error, requests)
	for range requests {
		go func() { errs <- getTraced(t, t.Context(), client, server.URL, reports, true) }()
	}
	for range requests {
		require.NoError(t, <-errs)
	}
	all := reports.all()
	require.Equal(t, requests, all["new"]+all["reused"], "every request got one connection")
	require.GreaterOrEqual(t, all["opened"], all["new"], "a connection opened for a request another one served is counted too")
}

func TestObservedDial_WithoutATraceIsTheDial(t *testing.T) {
	want := errors.New("the dialer's own")
	_, err := ObservedDial(func(context.Context, string, string) (net.Conn, error) { return nil, want })(t.Context(), "tcp", "x")
	require.Same(t, want, err)
}

// A nil observer costs nothing: the context is the caller's own.
func TestConnTrace_NoObserver(t *testing.T) {
	ctx := t.Context()
	require.Equal(t, ctx, WithHTTPConnTrace(ctx, nil, true))
	require.Equal(t, ctx, WithUpstreamConnObserver(ctx, nil))
	require.Nil(t, UpstreamConnObserverFrom(ctx))
	require.Nil(t, TraceGRPCDial(nil))
	var none *GRPCDialTrace
	require.Nil(t, none.Credentials(nil))
	none.Done(errors.New("ignored"))
}

// BenchmarkHTTPConnTrace is what watching a request's connection adds to sending it.
//
//	go test ./protocol/common/ -run '^$' -bench HTTPConnTrace -benchmem -count 10 -p 1
func BenchmarkHTTPConnTrace(b *testing.B) {
	reports := &countOnly{}
	b.Run("https", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			WithHTTPConnTrace(context.Background(), reports, true)
		}
	})
	b.Run("no observer", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			WithHTTPConnTrace(context.Background(), nil, true)
		}
	})
}

type countOnly struct{}

func (*countOnly) StageDone(UpstreamConnStage, time.Duration) {}
func (*countOnly) StageFailed(UpstreamConnStage)              {}
func (*countOnly) Opened()                                    {}
func (*countOnly) RequestSent(bool)                           {}
