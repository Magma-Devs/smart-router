package rpcsmartrouter

import (
	"context"
	"maps"
	"sort"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// gatheredCounter reads the value of the one series of a counter whose labels are exactly labels, or
// 0 when there is no such series yet.
func gatheredCounter(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, mtr := range mf.GetMetric() {
			lm := map[string]string{}
			for _, lp := range mtr.GetLabel() {
				lm[lp.GetName()] = lp.GetValue()
			}
			if maps.Equal(lm, labels) {
				return mtr.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// MAG-5244 — collectURLsOutOfRotation, the read-only step that turns the endpoints' own records into
// what the per-url out-of-rotation metrics publish.

// outFor finds the record of one url and sorts its reasons, which come from a map.
func outFor(t *testing.T, recs []metrics.URLOutOfRotation, provider, url string) metrics.URLOutOfRotation {
	t.Helper()
	for _, r := range recs {
		if r.Provider == provider && r.URL == url {
			sort.Strings(r.Reasons)
			return r
		}
	}
	t.Fatalf("no record for %s %s", provider, url)
	return metrics.URLOutOfRotation{}
}

func disableForTest(t *testing.T, e *routersession.Endpoint, reason routersession.EndpointDisableReason) {
	t.Helper()
	for i := uint64(0); i < routersession.MaxConsecutiveConnectionAttempts && e.IsEnabled(); i++ {
		e.MarkUnhealthy(reason)
	}
	require.False(t, e.IsEnabled())
}

func TestURLOutOfRotation_ReportsEachReasonThatHolds(t *testing.T) {
	healthy := ep("https://a.example", "provA", true)
	stuck := ep("https://b.example", "provB", true)
	require.True(t, stuck.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
	both := ep("https://c.example", "provC", true)
	disableForTest(t, both.Endpoint, routersession.EndpointDisableNodeError)
	require.True(t, both.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))

	recs, _ := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{healthy, stuck, both}, urlOutSeen{})

	require.Len(t, recs, 3, "every url is listed, in or out, so the publisher can clear the ones that came back")
	require.Empty(t, outFor(t, recs, "provA", "https://a.example").Reasons)
	require.Equal(t, []string{"head-stalled"}, outFor(t, recs, "provB", "https://b.example").Reasons)
	require.Equal(t, []string{"head-stalled", "node-error"}, outFor(t, recs, "provC", "https://c.example").Reasons)
}

func TestURLOutOfRotation_CountsAnExitOnceAcrossCycles(t *testing.T) {
	e := ep("https://a.example", "provA", true)
	eps := []*routersession.EndpointWithDirectConnection{e}
	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))

	recs, seen := collectURLsOutOfRotation(eps, urlOutSeen{})
	require.Equal(t, map[string]uint64{"head-stalled": 1}, outFor(t, recs, "provA", "https://a.example").WentOut)

	recs, seen = collectURLsOutOfRotation(eps, seen)
	require.Empty(t, outFor(t, recs, "provA", "https://a.example").WentOut, "still out, but it did not go out again")

	// Back and out again within one cycle: it read out at both cycles, so it is the same outage.
	require.True(t, e.Endpoint.RemoveStateReason(routersession.EndpointDisableHeadStalled))
	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 101))
	recs, seen = collectURLsOutOfRotation(eps, seen)
	require.Empty(t, outFor(t, recs, "provA", "https://a.example").WentOut)

	// In at one cycle, then out, back and out again before the next: the gauge would show one hold,
	// the count shows two.
	require.True(t, e.Endpoint.RemoveStateReason(routersession.EndpointDisableHeadStalled))
	_, seen = collectURLsOutOfRotation(eps, seen)
	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 102))
	require.True(t, e.Endpoint.RemoveStateReason(routersession.EndpointDisableHeadStalled))
	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 103))
	recs, _ = collectURLsOutOfRotation(eps, seen)
	require.Equal(t, map[string]uint64{"head-stalled": 2}, outFor(t, recs, "provA", "https://a.example").WentOut)
}

// A hold that started and ended between two cycles: nothing is out when the step looks, and it is
// still counted.
func TestURLOutOfRotation_CountsAHoldThatEndedBeforeTheCycle(t *testing.T) {
	e := ep("https://a.example", "provA", true)
	eps := []*routersession.EndpointWithDirectConnection{e}
	_, seen := collectURLsOutOfRotation(eps, urlOutSeen{})

	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
	require.True(t, e.Endpoint.RemoveStateReason(routersession.EndpointDisableHeadStalled))

	recs, _ := collectURLsOutOfRotation(eps, seen)
	rec := outFor(t, recs, "provA", "https://a.example")
	require.Empty(t, rec.Reasons)
	require.Equal(t, map[string]uint64{"head-stalled": 1}, rec.WentOut)
}

// The chart writes an archive url twice: two endpoints, one node, one series. Head-stall takes both
// out together, and that is one exit, not two.
func TestURLOutOfRotation_URLListedTwiceIsOneRecordAndOneExit(t *testing.T) {
	plain := ep("https://a.example", "provA", true)
	archive := ep("https://a.example", "provA", true)
	require.True(t, plain.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
	require.True(t, archive.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))

	recs, _ := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{plain, archive}, urlOutSeen{})

	require.Len(t, recs, 1)
	require.Equal(t, []string{"head-stalled"}, recs[0].Reasons)
	require.Equal(t, map[string]uint64{"head-stalled": 1}, recs[0].WentOut)
}

// One of the two entries of a url out is enough to show the url as out for that reason.
func TestURLOutOfRotation_URLListedTwiceIsOutWhenEitherEntryIs(t *testing.T) {
	plain := ep("https://a.example", "provA", true)
	archive := ep("https://a.example", "provA", true)
	disableForTest(t, archive.Endpoint, routersession.EndpointDisableUnreachable)

	recs, _ := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{plain, archive}, urlOutSeen{})

	require.Len(t, recs, 1)
	require.Equal(t, []string{"unreachable"}, recs[0].Reasons)
}

// A provider in both pools lists the same Endpoint twice. It is one endpoint.
func TestURLOutOfRotation_SameEndpointListedTwiceCountsOnce(t *testing.T) {
	e := ep("https://a.example", "provA", true)
	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
	dup := &routersession.EndpointWithDirectConnection{Endpoint: e.Endpoint, ProviderAddress: "provA", Backup: true}

	recs, seen := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{e, dup}, urlOutSeen{})

	require.Len(t, recs, 1)
	require.Equal(t, map[string]uint64{"head-stalled": 1}, recs[0].WentOut)
	require.Len(t, seen.counts, 1)
}

// The review's example: one node behind two entries dies. Normal requests take the plain entry out
// in one cycle, an archive request takes the archive entry out in the next. One node went out once:
// the url counts one exit, not one per entry.
func TestURLOutOfRotation_URLListedTwiceOutInTwoCyclesIsOneExit(t *testing.T) {
	plain := ep("https://a.example", "provA", true)
	archive := ep("https://a.example", "provA", true)
	eps := []*routersession.EndpointWithDirectConnection{plain, archive}

	disableForTest(t, plain.Endpoint, routersession.EndpointDisableUnreachable)
	recs, seen := collectURLsOutOfRotation(eps, urlOutSeen{})
	require.Equal(t, map[string]uint64{"unreachable": 1}, recs[0].WentOut, "cycle 1: the plain entry takes the url out")

	disableForTest(t, archive.Endpoint, routersession.EndpointDisableUnreachable)
	recs, seen = collectURLsOutOfRotation(eps, seen)
	require.Empty(t, recs[0].WentOut, "cycle 2: the archive entry joins an outage already counted")
	require.Equal(t, []string{"unreachable"}, recs[0].Reasons)

	// Both come back, then the node dies again: a new outage, counted again.
	require.True(t, plain.Endpoint.ResetHealth())
	require.True(t, archive.Endpoint.ResetHealth())
	recs, seen = collectURLsOutOfRotation(eps, seen)
	require.Empty(t, recs[0].Reasons)
	disableForTest(t, archive.Endpoint, routersession.EndpointDisableUnreachable)
	recs, _ = collectURLsOutOfRotation(eps, seen)
	require.Equal(t, map[string]uint64{"unreachable": 1}, recs[0].WentOut)
}

// The other entry going out for another reason while the url is out is the same outage.
func TestURLOutOfRotation_URLListedTwiceOtherReasonIsTheSameOutage(t *testing.T) {
	plain := ep("https://a.example", "provA", true)
	archive := ep("https://a.example", "provA", true)
	eps := []*routersession.EndpointWithDirectConnection{plain, archive}

	disableForTest(t, plain.Endpoint, routersession.EndpointDisableUnreachable)
	_, seen := collectURLsOutOfRotation(eps, urlOutSeen{})

	disableForTest(t, archive.Endpoint, routersession.EndpointDisableNodeError)
	recs, _ := collectURLsOutOfRotation(eps, seen)
	require.Empty(t, recs[0].WentOut)
	sort.Strings(recs[0].Reasons)
	require.Equal(t, []string{"node-error", "unreachable"}, recs[0].Reasons, "the gauge still shows both")
}

// The review's case: a url out for node-error that the head-stall step also marks. One outage, one
// exit, under the reason that took it out; the gauge shows both while they hold.
func TestURLOutOfRotation_SecondReasonWhileOutIsTheSameOutage(t *testing.T) {
	e := ep("https://a.example", "provA", true)
	eps := []*routersession.EndpointWithDirectConnection{e}
	_, seen := collectURLsOutOfRotation(eps, urlOutSeen{})

	disableForTest(t, e.Endpoint, routersession.EndpointDisableNodeError)
	recs, seen := collectURLsOutOfRotation(eps, seen)
	require.Equal(t, map[string]uint64{"node-error": 1}, recs[0].WentOut)

	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
	recs, seen = collectURLsOutOfRotation(eps, seen)
	require.Empty(t, recs[0].WentOut, "gaining a reason while out is not an exit")
	require.Len(t, recs[0].Reasons, 2)

	// Back in, then out again: a new outage.
	require.True(t, e.Endpoint.ResetHealth())
	require.True(t, e.Endpoint.RemoveStateReason(routersession.EndpointDisableHeadStalled))
	recs, seen = collectURLsOutOfRotation(eps, seen)
	require.Empty(t, recs[0].Reasons)
	require.True(t, e.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 200))
	recs, _ = collectURLsOutOfRotation(eps, seen)
	require.Equal(t, map[string]uint64{"head-stalled": 1}, recs[0].WentOut)
}

// Two reasons that arrive within one cycle are one exit, under the first of them in the order
// unreachable, node-error, head-stalled, verification-inconclusive, unspecified.
func TestURLOutOfRotation_TwoReasonsInOneCycleIsOneExitInOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setUp func(e *routersession.Endpoint)
		want  string
	}{
		{"node-error and head-stalled", func(e *routersession.Endpoint) {
			require.True(t, e.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
			disableForTest(t, e, routersession.EndpointDisableNodeError)
		}, "node-error"},
		{"unreachable and head-stalled", func(e *routersession.Endpoint) {
			require.True(t, e.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
			disableForTest(t, e, routersession.EndpointDisableUnreachable)
		}, "unreachable"},
		{"head-stalled and verification-inconclusive", func(e *routersession.Endpoint) {
			require.True(t, e.AddStateReason(routersession.EndpointDisableVerificationInconclusive, stallNow, 0))
			require.True(t, e.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
		}, "head-stalled"},
		{"verification-inconclusive and unspecified", func(e *routersession.Endpoint) {
			require.True(t, e.AddStateReason(routersession.EndpointDisableVerificationInconclusive, stallNow, 0))
			disableForTest(t, e, routersession.EndpointDisableUnspecified)
		}, "verification-inconclusive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := ep("https://a.example", "provA", true)
			eps := []*routersession.EndpointWithDirectConnection{e}
			_, seen := collectURLsOutOfRotation(eps, urlOutSeen{})
			tc.setUp(e.Endpoint)
			recs, _ := collectURLsOutOfRotation(eps, seen)
			require.Equal(t, map[string]uint64{tc.want: 1}, recs[0].WentOut)
		})
	}
}

// A ws/wss url takes no relay, so nothing takes it out of rotation: it gets no record, and so no
// zero counter series either.
func TestURLOutOfRotation_WebsocketURLHasNoRecord(t *testing.T) {
	conn, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: "wss://a.example"}, 5, "")
	require.NoError(t, err)
	wss := &routersession.EndpointWithDirectConnection{
		Endpoint:        &routersession.Endpoint{NetworkAddress: "wss://a.example", Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn}},
		ProviderAddress: "provA",
	}
	require.False(t, wss.Endpoint.ServesDirectRelays())

	recs, seen := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{wss, ep("https://a.example", "provA", true)}, urlOutSeen{})
	require.Len(t, recs, 1)
	require.Equal(t, "https://a.example", recs[0].URL)
	require.Len(t, seen.counts, 1)
}

// A pairing rebuild replaces the Endpoint objects, and the new one starts counting at zero. Its
// first exit counts when the url was in rotation before the rebuild. When the url was already out,
// it is the same outage carried across the rebuild, and adds nothing: the gauge never cleared
// either.
func TestURLOutOfRotation_RebuiltEndpoint(t *testing.T) {
	t.Run("url was in rotation: its first exit counts", func(t *testing.T) {
		old := ep("https://a.example", "provA", true)
		_, seen := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{old}, urlOutSeen{})

		rebuilt := ep("https://a.example", "provA", true)
		require.True(t, rebuilt.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
		recs, seen := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{rebuilt}, seen)

		require.Equal(t, map[string]uint64{"head-stalled": 1}, recs[0].WentOut)
		require.Len(t, seen.counts, 1, "the replaced endpoint is forgotten")
	})
	// A later verification pass that holds a url which served rebuilds its endpoint held (MAG-5134):
	// the url went out, under verification-inconclusive, and it is out for that reason.
	t.Run("url was in rotation, rebuilt held by verification: its exit counts", func(t *testing.T) {
		old := ep("https://a.example", "provA", true)
		_, seen := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{old}, urlOutSeen{})

		rebuilt := ep("https://a.example", "provA", true)
		require.True(t, rebuilt.Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, stallNow, 0))
		recs, _ := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{rebuilt}, seen)

		require.Equal(t, []string{"verification-inconclusive"}, recs[0].Reasons)
		require.Equal(t, map[string]uint64{"verification-inconclusive": 1}, recs[0].WentOut)
	})
	t.Run("url was already out: same outage", func(t *testing.T) {
		old := ep("https://a.example", "provA", true)
		require.True(t, old.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
		_, seen := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{old}, urlOutSeen{})

		rebuilt := ep("https://a.example", "provA", true)
		require.True(t, rebuilt.Endpoint.AddStateReason(routersession.EndpointDisableHeadStalled, stallNow, 100))
		recs, _ := collectURLsOutOfRotation([]*routersession.EndpointWithDirectConnection{rebuilt}, seen)

		require.Empty(t, recs[0].WentOut)
		require.Equal(t, []string{"head-stalled"}, recs[0].Reasons)
	})
}

// The server's own path, end to end through a real metrics manager: a url registered the way
// CreateSmartRouterEndpoint registers it goes out, and the series the probe step publishes carry
// exactly the labels of the url's other per-url series (the relay counter, written by the relay
// path), plus reason. A test of the collector or of the manager alone passes with the wiring wrong.
func TestURLOutOfRotation_ServerPublishesUnderTheURLsOwnLabels(t *testing.T) {
	const chain, provider = "OUTROT-WIRING-5244", "provider@outrotWiring"
	mm := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	listen := &routersession.RPCEndpoint{ChainID: chain, ApiInterface: spectypes.APIInterfaceRest}
	nodeURL := common.NodeUrl{Url: "http://outrot-wiring.example/api/v3", InternalPath: "/v3"}
	registerEndpointMetrics(mm, listen, nodeURL, provider)
	rpcss := &RPCSmartRouterServer{smartRouterEndpointMetrics: mm, listenEndpoint: listen}

	e := ep(nodeURL.Url, provider, true)
	eps := []*routersession.EndpointWithDirectConnection{e}
	rpcss.countURLRelayServiced(provider, nodeURL.Url)
	served := urlSeriesLabels(t, "rpc_endpoint_url_relays_serviced_total", provider)
	require.Len(t, served, 1)
	want := map[string]string{"reason": "node-error"}
	for k, v := range served[0] {
		want[k] = v
	}

	rpcss.publishURLsOutOfRotation(eps)
	require.Empty(t, urlSeriesLabels(t, "rpc_endpoint_url_out_of_rotation", provider), "in rotation: no gauge series")
	zeros := urlSeriesLabels(t, "rpc_endpoint_url_out_of_rotation_exits_total", provider)
	require.Len(t, zeros, 5, "in rotation: the counter is there at 0, once per reason it can count")
	reasons := make([]string, 0, len(zeros))
	for _, labels := range zeros {
		reasons = append(reasons, labels["reason"])
	}
	require.ElementsMatch(t, []string{"unreachable", "node-error", "access-refused", "head-stalled", "verification-inconclusive"}, reasons)

	// The tests share the default registry, so a run before this one (go test -count=N) left its count.
	exitsBefore := gatheredCounter(t, "rpc_endpoint_url_out_of_rotation_exits_total", want)
	disableForTest(t, e.Endpoint, routersession.EndpointDisableNodeError)
	rpcss.publishURLsOutOfRotation(eps)
	rpcss.publishURLsOutOfRotation(eps) // still out on the next cycle: no second exit
	require.Equal(t, []map[string]string{want}, urlSeriesLabels(t, "rpc_endpoint_url_out_of_rotation", provider))
	require.Contains(t, urlSeriesLabels(t, "rpc_endpoint_url_out_of_rotation_exits_total", provider), want)
	require.Equal(t, 1.0, gatheredCounter(t, "rpc_endpoint_url_out_of_rotation_exits_total", want)-exitsBefore)

	require.True(t, e.Endpoint.ResetHealth())
	rpcss.publishURLsOutOfRotation(eps)
	require.Empty(t, urlSeriesLabels(t, "rpc_endpoint_url_out_of_rotation", provider), "back in rotation: the gauge series goes")
	require.Len(t, urlSeriesLabels(t, "rpc_endpoint_url_out_of_rotation_exits_total", provider), 5, "the counter stays")
}
