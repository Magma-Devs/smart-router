package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-6269 through the real router: a listener, the relay path and the direct sender, to httptest
// upstreams. A url that answers every request with 403 is probed at once with the read its tracker
// polls with, leaves rotation when the probe is refused too, and comes back by the way every ejected
// url comes back, healthy polls and then probation.

// refusalBodies are what a serving upstream answers, per interface.
var refusalServedBodies = map[string]string{
	"jsonrpc":       `{"jsonrpc":"2.0","id":77,"result":"0x10"}`,
	"tendermintrpc": `{"jsonrpc":"2.0","id":77,"result":{"sync_info":{"latest_block_height":"16"}}}`,
	"rest":          `{"block":{"header":{"height":"17"}}}`,
}

// refusingUpstreamFor answers every request with 403 and a vendor's body while refusing is set, and
// with served otherwise, counting each request.
func refusingUpstreamFor(t *testing.T, refusing *atomic.Bool, hits *atomic.Int32, refusalBody, served string) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if refusing.Load() {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(refusalBody))
			return
		}
		_, _ = w.Write([]byte(served))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// withRefusalPath returns iface with the refusal path ServeRPCRequests builds, publishing to m.
func withRefusalPath(iface failedReplyInterface, m *fakeRefusalMetrics) failedReplyInterface {
	iface.configure = func(server *RPCSmartRouterServer) {
		server.refusals = newRefusalPath(iface.chainID, iface.apiInterface, m, server.refusalProbe, server.directRPCEndpoints, 0)
	}
	return iface
}

// "Done when: a provider that answers every request with 401, 402 or 403 leaves rotation after R-I's
// threshold and returns when its probe recovers. Tested through the real router on JSON-RPC,
// Tendermint RPC, REST and gRPC" (gRPC: TestRefusalPath_GRPCThroughTheRouter_MAG6269).
func TestRefusalPath_ThroughTheRouter_MAG6269(t *testing.T) {
	rand.InitRandomSeed()
	for _, iface := range failedReplyInterfaces() {
		served, ok := refusalServedBodies[iface.name]
		if !ok {
			continue // GraphQL: no latest-block read to probe with
		}
		t.Run(iface.name, func(t *testing.T) {
			var refusing atomic.Bool
			refusing.Store(true)
			var refuserHits atomic.Int32
			refuser := refusingUpstreamFor(t, &refusing, &refuserHits, `{"message":"API key has been disabled"}`, served)
			peer := answeringUpstream(t, http.StatusOK, served, "application/json")
			m := newFakeRefusalMetrics()
			iface.keyOwner = routersession.KeyOwnerCustomer
			send, endpoints, server := startFailedReplyRouterWithServer(t, withRefusalPath(iface, m), []string{refuser}, []string{peer})
			captured := captureLogs(t) // after the start: the chain parser's start rebuilds the log sink

			read := send()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, served, read.body, "the peer serves the request the refuser refused")
			server.refusals.probes.Wait()

			require.Equal(t, int32(2), refuserHits.Load(), "the refuser is asked once by the client and once by the probe")
			snapshot := endpoints[0].HealthSnapshot()
			require.False(t, snapshot.Enabled, "the refused probe takes the url out of rotation")
			require.Equal(t, routersession.EndpointDisableAccessRefused, snapshot.DisableReason)
			require.True(t, endpoints[1].IsEnabled(), "the peer stays in rotation")
			require.Equal(t, []string{"upstream-1/customer/escalated", "upstream-1/customer/open"}, m.series(), "the episode gauge carries the provider's key-owner")
			require.Equal(t, 1, m.counted(refusalSourceClient))
			require.Equal(t, 1, m.counted(refusalSourceProbe))
			events := 0
			for _, line := range captured.all() {
				if strings.Contains(line, `"event":"access_refused"`) {
					events++
					require.Contains(t, line, `"key_owner":"customer"`, "the access_refused event carries the provider's key-owner")
				}
			}
			require.Equal(t, 2, events, "the client's refusal and the probe's")

			read = send()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, int32(2), refuserHits.Load(), "a url out of rotation is not asked while a peer serves")

			// The vendor restores the key. Healthy polls after the ejection bring the url back, as the
			// probe loop applies them (runProbeCycleCore → RecordProbeVerdict).
			refusing.Store(false)
			reenabled := false
			for i := 1; i <= 3 && !reenabled; i++ {
				reenabled = endpoints[0].RecordProbeVerdict(snapshot.DisabledAt.Add(time.Duration(i)*time.Second), true, 3)
			}
			require.True(t, reenabled)
			// As the probe cycle does after a re-enable (releaseIfUsable): the provider every url of
			// which was out is released too.
			server.sessionManager.RestoreRecoveredProvider("upstream-1")
			before := refuserHits.Load()
			for range 8 {
				read = send()
				require.Equal(t, http.StatusOK, read.status, read.body)
			}
			require.Greater(t, refuserHits.Load(), before, "back in rotation, the url serves again")
		})
	}
}

// t6Interface is the REST chapter's router for T6: reads pinned to S1 with the rulebook's pin and no
// -strict, which keeps failover (Part I change log, 11 Nov). On main that is router-select-provider
// with router-select-provider-allow-retry: main's router-select-provider is strict without it (ticket
// 5711), where the rulebook's pin fails over unless -strict; that default is older than this ticket
// and left alone.
func t6Interface(t *testing.T) failedReplyInterface {
	t.Helper()
	var iface failedReplyInterface
	for _, candidate := range failedReplyInterfaces() {
		if candidate.name == "rest" {
			iface = candidate
		}
	}
	require.Equal(t, "rest", iface.name)
	iface.headers = map[string]string{
		common.SELECT_PROVIDER_HEADER_NAME:             "upstream-1",
		common.SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME: "true",
	}
	return iface
}

// accessRefusedLines is every access_refused line captured, parsed.
func accessRefusedLines(t *testing.T, captured *lockedLines) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, line := range captured.all() {
		var fields map[string]any
		if json.Unmarshal([]byte(line), &fields) != nil || fields["event"] != EventAccessRefused.Name {
			continue
		}
		lines = append(lines, fields)
	}
	return lines
}

// Rulebook Part V T6: S1 answers 401, 402 or 403 on the reads' route (one body holds "route not
// found"); three reads pinned to S1 without -strict each get 200 from S2 or S3, and there is one
// access_refused alert for S1. A refusal is read by its status whatever the body says (Part I §1, C6).
// S1's probe, the cheapest read on its base route (its latest block), is answered, so S1 stays in
// rotation and is asked first again: "Given A answers 403 once and its probe is answered, Then A stays
// in rotation; one alert for the episode, no escalation" (Part I R-I). The event is "written once per
// refusal", so there are three; T6's one event is the one alert, the episode ("Blocked: needs a
// structured read of the refusal alert"). Were S1 ejected, a read pinned to it would be
// PROVIDER_UNAVAILABLE (Part I R-C; TestRefusalPath_PinnedToAnEjectedProvider_MAG6269).
func TestRefusalPath_RESTT6_MAG6269(t *testing.T) {
	rand.InitRandomSeed()
	iface := t6Interface(t)
	refusals := []refusalReply{
		{http.StatusUnauthorized, `{"message":"invalid api key"}`},
		{http.StatusPaymentRequired, `{"message":"plan expired"}`},
		{http.StatusForbidden, `{"code":5,"message":"route not found","details":[]}`},
	}
	var reads, probes atomic.Int32
	s1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/blocks/latest") {
			probes.Add(1)
			_, _ = w.Write([]byte(`{"block":{"header":{"height":"17"}}}`))
			return
		}
		reply := refusals[int(reads.Add(1)-1)%len(refusals)]
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(reply.body))
	}))
	t.Cleanup(s1.Close)
	s2 := answeringUpstream(t, http.StatusOK, `{"block":{"header":{"height":"17"}},"from":"S2"}`, "application/json")
	s3 := answeringUpstream(t, http.StatusOK, `{"block":{"header":{"height":"17"}},"from":"S3"}`, "application/json")
	m := newFakeRefusalMetrics()
	send, endpoints, server := startFailedReplyRouterWithServer(t, withRefusalPath(iface, m), []string{s1.URL, s2, s3}, nil)
	captured := captureLogs(t) // after the start: the chain parser's start rebuilds the log sink

	for i := range 3 {
		read := send()
		require.Equal(t, http.StatusOK, read.status, "read %d: %s", i+1, read.body)
		require.True(t, strings.Contains(read.body, `"from":"S2"`) || strings.Contains(read.body, `"from":"S3"`), "read %d is served by S2 or S3: %s", i+1, read.body)
		server.refusals.probes.Wait()
	}
	require.Equal(t, int32(3), reads.Load(), "each read was asked of S1 first")
	require.Equal(t, int32(1), probes.Load(), "the first refusal sent one probe; the next two came inside its probe backoff")
	require.True(t, endpoints[0].IsEnabled(), "the answered probe keeps S1 in rotation")
	require.Equal(t, []string{"upstream-1/unknown/open"}, m.series(), "one refusal episode, for S1 alone, open and not escalated")
	require.Zero(t, m.escalations, "never escalated")
	require.Equal(t, 3, m.counted(refusalSourceClient), "the counter counts every refusal")
	require.Zero(t, m.counted(refusalSourceProbe))

	lines := accessRefusedLines(t, captured)
	statuses := make([]string, 0, len(lines))
	for _, line := range lines {
		require.Equal(t, "upstream-1", line["provider"], "every access_refused event names S1")
		require.Equal(t, refusalSourceClient, line["source"])
		require.Equal(t, false, line["probe"], "probe is a JSON boolean")
		statuses = append(statuses, fmt.Sprint(line["status"]))
	}
	require.Equal(t, []string{"401", "402", "403"}, statuses, "one event per refusal, the route-not-found body read by its status")
}

// Part I R-C: a pinned provider cannot be asked when router-select-provider or router-stickiness names
// a provider with no URL for this route that is not ejected and passed its checks. The request gets
// PROVIDER_UNAVAILABLE; it is the one case where an ejected URL is not asked. S1 refuses everything,
// its probe included. Read 1 is refused and, the pin not strict, retried on S2 or S3; the probe is
// refused, so S1 is ejected and its episode escalates once. Reads 2 and 3 pin a provider with no url
// left in rotation: they get PROVIDER_UNAVAILABLE and never reach S1. One access_refused event for S1's
// client refusal and one for its probe.
func TestRefusalPath_PinnedToAnEjectedProvider_MAG6269(t *testing.T) {
	rand.InitRandomSeed()
	iface := t6Interface(t)
	refusals := []refusalReply{
		{http.StatusForbidden, `{"code":5,"message":"route not found","details":[]}`},
		{http.StatusUnauthorized, `{"message":"invalid api key"}`},
	}
	var reads, probes, asked atomic.Int32
	s1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/blocks/latest") {
			probes.Add(1)
		} else {
			reads.Add(1)
		}
		reply := refusals[int(asked.Add(1)-1)%len(refusals)]
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(reply.body))
	}))
	t.Cleanup(s1.Close)
	s2 := answeringUpstream(t, http.StatusOK, `{"block":{"header":{"height":"17"}},"from":"S2"}`, "application/json")
	s3 := answeringUpstream(t, http.StatusOK, `{"block":{"header":{"height":"17"}},"from":"S3"}`, "application/json")
	m := newFakeRefusalMetrics()
	send, endpoints, server := startFailedReplyRouterWithServer(t, withRefusalPath(iface, m), []string{s1.URL, s2, s3}, nil)
	captured := captureLogs(t) // after the start: the chain parser's start rebuilds the log sink

	first := send()
	require.Equal(t, http.StatusOK, first.status, "read 1: %s", first.body)
	require.True(t, strings.Contains(first.body, `"from":"S2"`) || strings.Contains(first.body, `"from":"S3"`), "read 1 is retried on S2 or S3: %s", first.body)
	server.refusals.probes.Wait()
	require.Equal(t, int32(1), reads.Load(), "read 1 was asked of S1 first")
	require.Equal(t, int32(1), probes.Load(), "one probe, sent at once")
	require.False(t, endpoints[0].IsEnabled(), "the refused probe ejects S1")
	require.Equal(t, routersession.EndpointDisableAccessRefused, endpoints[0].HealthSnapshot().DisableReason)
	require.Equal(t, []string{"upstream-1/unknown/escalated", "upstream-1/unknown/open"}, m.series(), "one episode, escalated")

	for i := 2; i <= 3; i++ {
		read := send()
		require.Equal(t, http.StatusInternalServerError, read.status, "read %d: %s", i, read.body)
		require.Contains(t, read.body, "PROVIDER_UNAVAILABLE", "read %d pins a provider with no url left in rotation", i)
		require.NotContains(t, read.body, "route not found", "read %d never carries S1's bytes", i)
	}
	server.refusals.probes.Wait()
	require.Equal(t, int32(1), reads.Load(), "reads 2 and 3 never reach the ejected url")
	require.Equal(t, int32(1), probes.Load(), "an ejected url is not probed again: its polls are its way back")
	require.Equal(t, 1, m.escalations, "escalated once for the episode")

	lines := accessRefusedLines(t, captured)
	require.Len(t, lines, 2, "one event for S1's client refusal and one for its probe")
	for _, line := range lines {
		require.Equal(t, "upstream-1", line["provider"])
		switch line["source"] {
		case refusalSourceClient:
			require.Equal(t, "403", line["status"], "the route-not-found body read by its status")
			require.Equal(t, false, line["probe"])
		case refusalSourceProbe:
			require.Equal(t, true, line["probe"])
		default:
			t.Fatalf("unexpected source: %v", line)
		}
	}
}

// refusingGRPCNode answers every call, reflection included, with code and a vendor's message.
func refusingGRPCNode(t *testing.T, code codes.Code, message string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.ForceServerCodec(stalledReflectionCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		var body []byte
		_ = stream.RecvMsg(&body)
		return status.Error(code, message)
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// forbiddingGRPCGateway is a gateway in front of a gRPC node that answers every request with an HTTP
// 403 page, over HTTP/2 without TLS as a gRPC client speaks to it.
func forbiddingGRPCGateway(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("<html><body>403 Forbidden</body></html>"))
		}),
		Protocols:         &protocols,
		ReadHeaderTimeout: time.Second,
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })
	return lis.Addr().String()
}

// gRPC through the relay path, as the gRPC listener hands a call on: PERMISSION_DENIED,
// UNAUTHENTICATED, and a gateway's HTTP 403 that grpc-go reports in its own words, are each a
// refusal; the url is probed, through its own connection with the method header the poller sends,
// and leaves rotation when the probe is refused.
func TestRefusalPath_GRPCThroughTheRouter_MAG6269(t *testing.T) {
	for name, address := range map[string]func(t *testing.T) string{
		"PERMISSION_DENIED": func(t *testing.T) string {
			return refusingGRPCNode(t, codes.PermissionDenied, "API key has been disabled")
		},
		"UNAUTHENTICATED": func(t *testing.T) string { return refusingGRPCNode(t, codes.Unauthenticated, "missing api key") },
		"gateway 403":     forbiddingGRPCGateway,
	} {
		t.Run(name, func(t *testing.T) {
			server, provider, url := newSingleGRPCNodeRouter(t, address(t))
			m := newFakeRefusalMetrics()
			probe := func(ctx context.Context, _ *routersession.Endpoint, conn routersession.DirectRPCConnection) error {
				_, err := conn.SendRequest(ctx, []byte{0x08, 0x01}, map[string]string{routersession.GRPCMethodHeader: grpcRateLimitTestMethod})
				return err
			}
			server.refusals = newRefusalPath("GRPCRL", "grpc", m, probe, server.directRPCEndpoints, 0)
			captured := captureLogs(t)

			relayGRPCCall(t, server)
			server.refusals.probes.Wait()

			endpoints := server.directRPCEndpoints()
			require.Len(t, endpoints, 1)
			require.Equal(t, url, endpoints[0].Endpoint.NetworkAddress)
			snapshot := endpoints[0].Endpoint.HealthSnapshot()
			require.False(t, snapshot.Enabled, "the refused probe takes the url out of rotation")
			require.Equal(t, routersession.EndpointDisableAccessRefused, snapshot.DisableReason)
			require.Equal(t, []string{provider + "/unknown/escalated", provider + "/unknown/open"}, m.series())
			require.Equal(t, 1, m.counted(refusalSourceProbe))
			require.Positive(t, m.counted(refusalSourceClient))

			var client string
			for _, line := range captured.all() {
				if strings.Contains(line, `"event":"access_refused"`) && strings.Contains(line, `"source":"client"`) {
					client = line
				}
			}
			// The log's own redaction withholds the method's last segment (log-redaction rules).
			require.Contains(t, client, `"method":"test.v1.Node/`, "the client's refusal names the method")
		})
	}
}
