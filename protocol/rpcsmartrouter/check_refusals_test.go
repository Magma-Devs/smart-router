package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// MAG-6269: the refusal path's reading of a verification pass (check_refusals.go), with a fake prober,
// a fake clock and a recorder of what it publishes. The real boot drives it in check_refusals_e2e_test.go.

func checkRefusalOf(url string, refused bool, statusCode int) chainlib.URLRouterRefusal {
	asked := chainlib.URLRouterRefusal{URL: common.NodeUrl{Url: url}, Refused: refused}
	if statusCode != 0 {
		asked.Refusal = &chainlib.NodeRefusal{Status: statusCode, Body: []byte(`{"error":"invalid api key"}`)}
	}
	return asked
}

func bootPassOf(urls ...chainlib.URLRouterRefusal) checkPass {
	return checkPass{source: refusalSourceBoot, provider: "A", keyOwner: routersession.KeyOwnerCustomer, urls: urls}
}

// The boot pass runs before the listener's path exists: the sink holds what it met, and hands it
// over, in order, when the path is attached. A pass after that reaches the path at once. The passes
// are real: the url answers 401 to every request.
func TestCheckRefusals_TheSinkHoldsTheBootPassUntilThePathExists_MAG6269(t *testing.T) {
	up := newFakeUpstreams(t)
	dead := common.NodeUrl{Url: up.httpURL("/sink/" + upDead)}
	provider := staticProvider("ETH1", common.NodeUrl{Url: up.httpURL("/sink/" + upArchive)}, dead)
	provider.Name = "A"
	sink := newCheckRefusalSink()
	bootCtx := withCheckRefusalSink(common.WithErrorSource(t.Context(), common.ErrorSourceBoot), sink)
	admission, err := validateProviderCollections(bootCtx, provider, liveParser(t, "ETH1", true), 20*time.Second)
	require.NoError(t, err)
	require.True(t, admission.RefusesURL(dead))

	m := newFakeRefusalMetrics()
	rp, _ := newTestRefusalPath(m, nil, nil)
	require.Zero(t, m.counted(refusalSourceBoot), "nothing is published before the path exists")
	sink.attach(rp)
	require.Equal(t, 1, m.counted(refusalSourceBoot), "the boot pass's refusal, handed over on attach")
	require.Equal(t, []string{"A/unknown/open"}, m.series())

	reverifyCtx := withCheckRefusalSink(common.WithErrorSource(t.Context(), common.ErrorSourceReverify), sink)
	_, err = validateProviderCollections(reverifyCtx, provider, liveParser(t, "ETH1", true), 20*time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, m.counted(refusalSourceReverify), "a later pass reaches the path at once")
	require.Equal(t, 1, m.escalations, "the url's second refused check escalates, once")

	// The control: a pass under a ctx with no sink publishes nothing.
	_, err = validateProviderCollections(common.WithErrorSource(t.Context(), common.ErrorSourceReverify), provider, liveParser(t, "ETH1", true), 20*time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, m.counted(refusalSourceReverify))
}

// A url a check holds out for its refusal is out of rotation for the refusal itself, as an ejected
// url is: the episode does not end because the pairing does not have it ("removed by a check" is a
// check refusing it for another reason). It is not probed: it has no connection, and its retry is
// its probe.
func TestCheckRefusals_AURLTheCheckHoldsOutKeepsTheEpisodeOpen_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	p := &fakeProber{answer: func() error { return nil }}
	rp, clock := newTestRefusalPath(m, p, func() []*routersession.EndpointWithDirectConnection { return nil })
	rp.observeChecks(bootPassOf(checkRefusalOf("https://a.example/key", true, http.StatusUnauthorized)))
	require.Equal(t, []string{"A/customer/open"}, m.series())
	clock.Advance(time.Hour)
	rp.expire()
	require.Equal(t, []string{"A/customer/open"}, m.series(), "held out for the refusal: the episode stays open")
	rp.probes.Wait()
	require.Zero(t, p.calls.Load(), "a url out of the pairing has no connection to probe")
	require.Zero(t, m.escalations)

	// A later check refuses the url for another reason: a check removed it, and the episode ends.
	rp.observeChecks(checkPass{
		source: refusalSourceReverify, provider: "A", keyOwner: routersession.KeyOwnerCustomer,
		urls: []chainlib.URLRouterRefusal{checkRefusalOf("https://a.example/key", true, 0)},
	})
	rp.expire()
	require.Empty(t, m.series(), "removed by a check: the alert resolves")
}

// A url the check held out is answered when a pass admits it, and back when the pairing has it: the
// episode then ends the usual way, after the quiet window. A pass that met only rate limits on the
// url is no answer (a 429, R-I).
func TestCheckRefusals_AnAdmittedURLAnswersItsRefusal_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	endpoint, conn := refusalTestEndpoint(t, "https://a.example/key")
	var paired []*routersession.EndpointWithDirectConnection
	rp, clock := newTestRefusalPath(m, &fakeProber{answer: func() error { return nil }}, func() []*routersession.EndpointWithDirectConnection { return paired })
	rp.observeChecks(bootPassOf(checkRefusalOf(endpoint.NetworkAddress, true, http.StatusForbidden)))

	throttled := checkRefusalOf(endpoint.NetworkAddress, false, 0)
	throttled.Throttled = true
	rp.observeChecks(checkPass{source: refusalSourceReverify, provider: "A", keyOwner: routersession.KeyOwnerCustomer, urls: []chainlib.URLRouterRefusal{throttled}})
	clock.Advance(time.Hour)
	rp.expire()
	require.Equal(t, []string{"A/customer/open"}, m.series(), "a rate-limited retry answers nothing")

	rp.observeChecks(checkPass{
		source: refusalSourceReverify, provider: "A", keyOwner: routersession.KeyOwnerCustomer,
		urls: []chainlib.URLRouterRefusal{checkRefusalOf(endpoint.NetworkAddress, false, 0)},
	})
	paired = []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerCustomer}}
	rp.expire()
	require.Empty(t, m.series(), "answered, back in the pairing, and quiet for the window: the episode ends")
	require.Zero(t, m.escalations)
}

// A refusal a check met on a url the pass kept (a refused add-on, a Warning check) is a url in
// rotation refusing the router: it is probed at once over its connection, as on any other path.
func TestCheckRefusals_ARefusalOnAURLThePassKeptIsProbed_MAG6269(t *testing.T) {
	m := newFakeRefusalMetrics()
	endpoint, conn := refusalTestEndpoint(t, "https://a.example/key")
	p := &fakeProber{answer: refused403}
	paired := []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerCustomer}}
	rp, _ := newTestRefusalPath(m, p, func() []*routersession.EndpointWithDirectConnection { return paired })
	rp.observeChecks(checkPass{
		source: refusalSourceReverify, provider: "A", keyOwner: routersession.KeyOwnerCustomer,
		urls: []chainlib.URLRouterRefusal{checkRefusalOf(endpoint.NetworkAddress, false, http.StatusUnauthorized)},
	})
	rp.probes.Wait()
	require.Equal(t, int32(1), p.calls.Load(), "probed at once")
	require.Equal(t, 1, m.counted(refusalSourceReverify))
	require.Equal(t, 1, m.counted(refusalSourceProbe))
	require.False(t, endpoint.IsEnabled(), "the refused probe ejects the url")
	require.Equal(t, 1, m.escalations)
}

// The pass's ctx says whose it is: boot, else a re-verification.
func TestCheckRefusals_TheSourceIsTheContexts_MAG6269(t *testing.T) {
	sink := newCheckRefusalSink()
	require.Nil(t, checkRefusalSinkOf(context.Background()))
	require.Same(t, sink, checkRefusalSinkOf(withCheckRefusalSink(context.Background(), sink)))
	require.Equal(t, context.Background(), withCheckRefusalSink(context.Background(), nil), "no sink, no tag")
}

// A url a check held out for its refusal is not back while the pairing has it only held
// (verification-inconclusive): no pass let it into rotation. A held url a check refuses is refused at
// once (MAG-6424), and until the refusing pass replaces the pairing, the pairing still has it held; a
// probe cycle in between reads it as still out for its refusal, and the episode stays open.
func TestCheckRefusals_AURLThePairingHasOnlyHeldIsNotBack_MAG6424(t *testing.T) {
	m := newFakeRefusalMetrics()
	endpoint, conn := refusalTestEndpoint(t, "https://a.example/key")
	require.True(t, endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0))
	paired := []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerCustomer}}
	rp, clock := newTestRefusalPath(m, &fakeProber{answer: func() error { return nil }}, func() []*routersession.EndpointWithDirectConnection { return paired })
	rp.observeChecks(checkPass{
		source: refusalSourceReverify, provider: "A", keyOwner: routersession.KeyOwnerCustomer,
		urls: []chainlib.URLRouterRefusal{checkRefusalOf(endpoint.NetworkAddress, true, http.StatusUnauthorized)},
	})
	clock.Advance(time.Hour)
	rp.expire()
	require.Equal(t, []string{"A/customer/open"}, m.series(), "the pairing has it only held: still out for its refusal")
}
