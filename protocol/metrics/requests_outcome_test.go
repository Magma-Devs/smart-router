package metrics

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// requestsOutcome is smartrouter_requests_outcome_total summed over the series whose labels hold
// every label in want.
func requestsOutcome(t *testing.T, m *SmartRouterMetricsManager, want map[string]string) float64 {
	t.Helper()
	return sumMatching(t, m.requestsOutcomeTotal, want)
}

func sumMatching(t *testing.T, vec *prometheus.CounterVec, want map[string]string) float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 64)
	go func() {
		vec.Collect(ch)
		close(ch)
	}()
	total := 0.0
	for metric := range ch {
		var written dto.Metric
		require.NoError(t, metric.Write(&written))
		labels := map[string]string{}
		for _, pair := range written.GetLabel() {
			labels[pair.GetName()] = pair.GetValue()
		}
		matches := true
		for name, value := range want {
			if labels[name] != value {
				matches = false
				break
			}
		}
		if matches {
			total += written.GetCounter().GetValue()
		}
	}
	return total
}

// outcomeRequest is a request the router stamped with outcome.
func outcomeRequest(method string, outcome RequestOutcome) *RelayMetrics {
	rm := customerRequest("acme", method, true, 10)
	rm.Outcome = outcome
	return rm
}

// Part I R-D: one increment per client request, under its outcome from the closed list, with
// write_outcome, write, not_found and client_gone always set. not_found sits beside an answer only.
func TestRequestsOutcome_CountsEachRequestOnceByItsOutcome(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request func() *RelayMetrics
		want    map[string]string
	}{
		{
			"an answer", func() *RelayMetrics { return outcomeRequest("eth_call", RequestOutcomeAnswer) },
			map[string]string{"outcome": "answer", "write_outcome": "none", "write": "false", "not_found": "false", "client_gone": "false"},
		},
		{"a forwarded not-found reply is an answer", func() *RelayMetrics {
			rm := outcomeRequest("eth_call", RequestOutcomeAnswer)
			rm.NotFound = true
			return rm
		}, map[string]string{"outcome": "answer", "not_found": "true"}},
		{"not_found sits beside an answer only", func() *RelayMetrics {
			rm := outcomeRequest("eth_call", RequestOutcomeCallerError)
			rm.NotFound = true
			return rm
		}, map[string]string{"outcome": "caller_error", "not_found": "false"}},
		{
			"over_limit", func() *RelayMetrics { return outcomeRequest("eth_getLogs", RequestOutcomeOverLimit) },
			map[string]string{"outcome": "over_limit"},
		},
		{
			"a provider fault", func() *RelayMetrics { return outcomeRequest("eth_call", RequestOutcomeProviderFault) },
			map[string]string{"outcome": "provider_fault"},
		},
		{
			"the router's own reply", func() *RelayMetrics { return outcomeRequest("eth_call", RequestOutcomeNoProviderAnswer) },
			map[string]string{"outcome": "router:NO_PROVIDER_ANSWER"},
		},
		{"a write and its outcome", func() *RelayMetrics {
			rm := outcomeRequest("eth_sendRawTransaction", RequestOutcomeOutcomeUnknown)
			rm.Write, rm.WriteOutcome = true, WriteOutcomeUnknown
			return rm
		}, map[string]string{"outcome": "router:OUTCOME_UNKNOWN", "write": "true", "write_outcome": "unknown"}},
		{"a write whose reply names no outcome", func() *RelayMetrics {
			rm := outcomeRequest("eth_sendRawTransaction", RequestOutcomeAnswer)
			rm.Write = true
			return rm
		}, map[string]string{"outcome": "answer", "write": "true", "write_outcome": "none"}},
		{"a write outcome outside the list is none", func() *RelayMetrics {
			rm := outcomeRequest("eth_sendRawTransaction", RequestOutcomeAnswer)
			rm.Write, rm.WriteOutcome = true, "maybe"
			return rm
		}, map[string]string{"write_outcome": "none"}},
		{"a client that hung up", func() *RelayMetrics {
			rm := outcomeRequest("eth_call", RequestOutcomeAnswer)
			rm.ClientGone = true
			return rm
		}, map[string]string{"outcome": "answer", "client_gone": "true"}},
		{"a request refused before its method could be read", func() *RelayMetrics {
			rm := outcomeRequest("", RequestOutcomeRequestRefused)
			rm.Success = false
			return rm
		}, map[string]string{"outcome": "router:REQUEST_REFUSED", "method": UnparsedRequestMethod}},
		{"a gRPC call the gate refused for a method the spec lists keeps the method", func() *RelayMetrics {
			rm := outcomeRequest("", RequestOutcomeRequestRefused)
			rm.Success, rm.RefusedMethod = false, "cosmos.bank.v1beta1.Query/Balance"
			return rm
		}, map[string]string{"outcome": "router:REQUEST_REFUSED", "method": "cosmos.bank.v1beta1.Query/Balance"}},
		{"an unlisted api named by URL is withheld", func() *RelayMetrics {
			rm := outcomeRequest("Default-/cosmos/bank/v1beta1/balances/cosmos1secret", RequestOutcomeCannotServe)
			rm.MethodWithheld = true
			return rm
		}, map[string]string{"outcome": "cannot_serve", "method": DefaultMethodRedacted}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestMetricsManager(t)
			m.SetRelayMetrics(tc.request(), nil)
			require.Equal(t, 1.0, requestsOutcome(t, m, nil), "exactly one request counted")
			require.Equal(t, 1.0, requestsOutcome(t, m, tc.want))
		})
	}
}

// R-D: "No other label value is allowed." A request the router did not classify (no outcome: a
// subscribe, a cross-validated request) or one under a value outside the closed list is not
// counted on the new family; the customer families count it as before.
func TestRequestsOutcome_CountsNothingOutsideTheClosedList(t *testing.T) {
	m := newTestMetricsManager(t)

	m.SetRelayMetrics(customerRequest("acme", "eth_subscribe", false, 0), fmt.Errorf("subscribe failed"))
	m.SetRelayMetrics(outcomeRequest("eth_call", "success"), nil)
	m.SetRelayMetrics(outcomeRequest("eth_call", "router:SOMETHING_NEW"), nil)

	require.Zero(t, requestsOutcome(t, m, nil))
	require.Equal(t, 1.0, testutil.ToFloat64(m.customerRequestsTotal.WithLabelValues("ETH1", "jsonrpc", "acme", "eth_subscribe")),
		"the customer families still count every request with a method")
	require.Equal(t, 2.0, testutil.ToFloat64(m.customerRequestsTotal.WithLabelValues("ETH1", "jsonrpc", "acme", "eth_call")))
}

// The customer families keep main's labels and meaning beside the new family (R-D: retiring them is
// a release step): a caller's mistake still counts there as a failed request, as on main.
func TestRequestsOutcome_LeavesTheCustomerFamiliesAsTheyWere(t *testing.T) {
	m := newTestMetricsManager(t)

	callers := outcomeRequest("eth_call", RequestOutcomeCallerError)
	callers.Success = false
	m.SetRelayMetrics(callers, fmt.Errorf("execution reverted"))

	require.Equal(t, 1.0, testutil.ToFloat64(m.customerRequestsTotal.WithLabelValues("ETH1", "jsonrpc", "acme", "eth_call")))
	require.Equal(t, 1.0, testutil.ToFloat64(m.customerRequestsFailed.WithLabelValues("ETH1", "jsonrpc", "acme", "eth_call")))
	require.Equal(t, 1.0, requestsOutcome(t, m, map[string]string{"outcome": "caller_error", "method": "eth_call"}))
}

// The customer label is normalised once per request: a customer past the label rules counts one
// overflow, however many families count the request. A request refused before its method could be
// read, which the customer families never counted, spends none of the per-spec customer budget.
func TestRequestsOutcome_NormalisesTheCustomerOnce(t *testing.T) {
	m := newTestMetricsManager(t)
	tooLong := strings.Repeat("x", maxCustomerLabelLength+1)

	overflowing := outcomeRequest("eth_call", RequestOutcomeAnswer)
	overflowing.ProjectHash = tooLong
	m.SetRelayMetrics(overflowing, nil)
	require.Equal(t, 1.0, testutil.ToFloat64(m.customerOverflow.WithLabelValues("ETH1")), "one overflow for one request")
	require.Equal(t, 1.0, requestsOutcome(t, m, map[string]string{"customer": CustomerOther}))

	unparsed := outcomeRequest("", RequestOutcomeRequestRefused)
	unparsed.ProjectHash = "never-seen"
	m.SetRelayMetrics(unparsed, nil)
	require.NotContains(t, m.customers.admitted["ETH1"], "never-seen", "a method-less request admits no customer")
	require.Equal(t, 1.0, testutil.ToFloat64(m.customerOverflow.WithLabelValues("ETH1")), "and counts no overflow")
	require.Equal(t, 1.0, requestsOutcome(t, m, map[string]string{"method": UnparsedRequestMethod, "customer": CustomerOther}))

	admitted := outcomeRequest("eth_call", RequestOutcomeAnswer)
	admitted.ProjectHash = "acme"
	m.SetRelayMetrics(admitted, nil)
	again := outcomeRequest("", RequestOutcomeRequestRefused)
	again.ProjectHash = "acme"
	m.SetRelayMetrics(again, nil)
	require.Equal(t, 1.0, requestsOutcome(t, m, map[string]string{"method": UnparsedRequestMethod, "customer": "acme"}),
		"an admitted customer keeps its label")
}

// A batch's write_outcome is the worst of its writes' (Part I R-D: "unknown > rejected > not_sent >
// accepted"); a request that states none is passed over.
func TestWorstWriteOutcome(t *testing.T) {
	for _, tc := range []struct {
		outcomes []string
		want     string
	}{
		{nil, ""},
		{[]string{"-", "-"}, ""},
		{[]string{"-", WriteOutcomeAccepted}, WriteOutcomeAccepted},
		{[]string{WriteOutcomeAccepted, WriteOutcomeNotSent}, WriteOutcomeNotSent},
		{[]string{WriteOutcomeRejected, WriteOutcomeNotSent}, WriteOutcomeRejected},
		{[]string{WriteOutcomeRejected, WriteOutcomeUnknown, WriteOutcomeAccepted}, WriteOutcomeUnknown},
		{[]string{"see-log"}, ""},
	} {
		require.Equal(t, tc.want, WorstWriteOutcome(tc.outcomes), "%v", tc.outcomes)
	}
}
