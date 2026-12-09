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

// customerRequest builds the RelayMetrics a listener hands to SetRelayMetrics, with Success
// already set the way RPCConsumerLogs.AddMetricFor* sets it.
func customerRequest(customer, method string, success bool, latencyMs int64) *RelayMetrics {
	rm := NewRelayAnalytics(customer, "ETH1", "jsonrpc")
	rm.ApiMethod = method
	rm.Success = success
	rm.Latency = latencyMs
	return rm
}

// customerTotal is smartrouter_customer_requests_total summed over the series whose labels hold
// every label in want.
func customerTotal(t *testing.T, m *SmartRouterMetricsManager, want map[string]string) float64 {
	t.Helper()
	return sumMatching(t, m.customerRequestsTotal, want)
}

// customerFailed is smartrouter_customer_requests_failed_total, summed as customerTotal is.
func customerFailed(t *testing.T, m *SmartRouterMetricsManager, want map[string]string) float64 {
	t.Helper()
	return sumMatching(t, m.customerRequestsFailed, want)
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

func TestSetRelayMetrics_CountsOncePerRequestByCustomerAndMethod(t *testing.T) {
	m := newTestMetricsManager(t)

	m.SetRelayMetrics(customerRequest("acme", "eth_call", true, 40), nil)
	m.SetRelayMetrics(customerRequest("acme", "eth_call", false, 0), fmt.Errorf("upstream failed"))
	m.SetRelayMetrics(customerRequest("acme", "eth_blockNumber", true, 10), nil)
	m.SetRelayMetrics(customerRequest("globex", "eth_call", true, 25), nil)

	acmeCall := map[string]string{"customer": "acme", "method": "eth_call"}
	require.Equal(t, 2.0, customerTotal(t, m, acmeCall))
	require.Equal(t, 1.0, customerFailed(t, m, acmeCall))
	require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"customer": "acme", "method": "eth_blockNumber"}))
	require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"customer": "globex", "method": "eth_call"}))
	require.Zero(t, customerFailed(t, m, map[string]string{"customer": "globex", "method": "eth_call"}))
}

// The success rate counts only the router's and providers' failures (MAG-5250): each request is
// counted once under its outcome, a failure also under its reason, a not-found reply as a success
// beside not_found="true", and a caller's error outside the rate. Without an outcome set by the
// router, the error alone decides, as before.
func TestSetRelayMetrics_CountsEachRequestByItsOutcome(t *testing.T) {
	stamped := func(outcome RequestOutcome, reason string, notFound bool) *RelayMetrics {
		rm := customerRequest("acme", "eth_call", true, 10)
		rm.Outcome, rm.FailureReason, rm.NotFound = outcome, reason, notFound
		return rm
	}
	for _, tc := range []struct {
		name       string
		request    *RelayMetrics
		err        error
		outcome    string
		notFound   string
		failReason string // "" when no failure is counted
	}{
		{"an answer", stamped(RequestOutcomeSuccess, "", false), nil, "success", "false", ""},
		{"a not-found reply", stamped(RequestOutcomeSuccess, "", true), nil, "success", "true", ""},
		{"the caller's error", stamped(RequestOutcomeCallerError, "", false), nil, "caller_error", "false", ""},
		{"a caller's error is never a not-found reply", stamped(RequestOutcomeCallerError, "", true), nil, "caller_error", "false", ""},
		{"a provider fault", stamped(RequestOutcomeFailure, FailureReasonProviderFault, false), nil, "failure", "false", FailureReasonProviderFault},
		{"cannot serve here", stamped(RequestOutcomeFailure, FailureReasonCannotServe, false), nil, "failure", "false", FailureReasonCannotServe},
		{"an unknown reply", stamped(RequestOutcomeFailure, FailureReasonUnknown, false), nil, "failure", "false", FailureReasonUnknown},
		{"a failure with no reason", stamped(RequestOutcomeFailure, "", false), nil, "failure", "false", FailureReasonUnclassified},
		{"no outcome, no error", customerRequest("acme", "eth_call", true, 10), nil, "success", "false", ""},
		{"no outcome, an error", customerRequest("acme", "eth_call", false, 0), fmt.Errorf("subscribe failed"), "failure", "false", FailureReasonUnclassified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestMetricsManager(t)
			m.SetRelayMetrics(tc.request, tc.err)
			require.Equal(t, 1.0, customerTotal(t, m, nil), "one request")
			require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"outcome": tc.outcome, "not_found": tc.notFound}))
			if tc.failReason == "" {
				require.Zero(t, customerFailed(t, m, nil), "no failure")
				return
			}
			require.Equal(t, 1.0, customerFailed(t, m, nil), "one failure")
			require.Equal(t, 1.0, customerFailed(t, m, map[string]string{"reason": tc.failReason}))
		})
	}
}

// A request refused before its method could be read is the caller's error, counted under
// method="unparsed"; a request with no method that is not one never reached a chain call.
func TestSetRelayMetrics_CountsAnUnparsedRefusalAsTheCallersError(t *testing.T) {
	m := newTestMetricsManager(t)

	refused := customerRequest("acme", "", false, 0)
	refused.Outcome = RequestOutcomeCallerError
	m.SetRelayMetrics(refused, fmt.Errorf("invalid character 'x' looking for beginning of value"))
	m.SetRelayMetrics(customerRequest("acme", "", false, 0), fmt.Errorf("the listener could not read the frame"))

	require.Equal(t, 1.0, customerTotal(t, m, nil))
	require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"method": UnparsedRequestMethod, "outcome": "caller_error"}))
	require.Zero(t, customerFailed(t, m, nil))
}

// Latency is observed for successful requests only, like smartrouter_end_to_end_latency: a failed
// request has no completion latency (SendParsedRelay stamps Latency on success only).
func TestSetRelayMetrics_ObservesLatencyOnSuccessOnly(t *testing.T) {
	m := newTestMetricsManager(t)

	m.SetRelayMetrics(customerRequest("acme", "eth_call", true, 40), nil)
	m.SetRelayMetrics(customerRequest("acme", "eth_call", false, 0), fmt.Errorf("upstream failed"))

	require.Equal(t, 1, testutil.CollectAndCount(m.customerEndToEndLatency))
	hist, ok := m.customerEndToEndLatency.WithLabelValues("ETH1", "jsonrpc", "acme").(prometheus.Histogram)
	require.True(t, ok, "the end-to-end latency vector holds histograms")
	require.Equal(t, 1, histogramSampleCount(t, hist))
}

func TestSetRelayMetrics_SkipsWhatIsNotARequest(t *testing.T) {
	m := newTestMetricsManager(t)

	// A push on an open subscription is usage the OTel sink bills, not a request the client made.
	m.SetRelayMetrics(customerRequest("acme", SubscriptionDeliveryMethod, true, 0), nil)
	// A request with no method the router did not refuse as the caller's never reached a chain call.
	m.SetRelayMetrics(customerRequest("acme", "", false, 0), fmt.Errorf("unsupported method"))
	m.SetRelayMetrics(nil, nil)

	require.Zero(t, testutil.CollectAndCount(m.customerRequestsTotal))
	require.Zero(t, testutil.CollectAndCount(m.customerEndToEndLatency))
}

func TestSetRelayMetrics_BatchMethodIsCollapsed(t *testing.T) {
	m := newTestMetricsManager(t)

	m.SetRelayMetrics(customerRequest("acme", joinedBatchName("eth_call", "eth_call", "eth_getBalance"), true, 30), nil)

	// The method label goes through the same normalization as smartrouter_requests_total.
	want := m.normalizeBodyNamedMethodLabel("ETH1", joinedBatchName("eth_call", "eth_call", "eth_getBalance"))
	require.NotContains(t, want, batchMethodSeparator)
	require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"customer": "acme", "method": want}))
}

func TestNormalizeCustomerLabel_CapsPerSpecAndIsStable(t *testing.T) {
	m := newTestMetricsManager(t)

	first := m.normalizeCustomerLabel("ETH1", "customer-0")
	require.Equal(t, "customer-0", first)

	distinct := map[string]struct{}{}
	for i := range maxCustomersPerSpec * 2 {
		distinct[m.normalizeCustomerLabel("ETH1", fmt.Sprintf("customer-%d", i))] = struct{}{}
	}
	require.Len(t, distinct, maxCustomersPerSpec+1, "admitted customers plus the overflow bucket")
	require.Contains(t, distinct, CustomerOther)
	require.Positive(t, testutil.ToFloat64(m.customerOverflow.WithLabelValues("ETH1")))

	// Admission never evicts: a customer admitted before the cap bound keeps its own series.
	require.Equal(t, first, m.normalizeCustomerLabel("ETH1", "customer-0"))
	// Budgets are per spec.
	require.Equal(t, "customer-9999", m.normalizeCustomerLabel("SOLANA", "customer-9999"))
	// The overflow value passes through without spending budget or counting overflow again.
	before := testutil.ToFloat64(m.customerOverflow.WithLabelValues("SOLANA"))
	require.Equal(t, CustomerOther, m.normalizeCustomerLabel("SOLANA", CustomerOther))
	require.Equal(t, before, testutil.ToFloat64(m.customerOverflow.WithLabelValues("SOLANA")))
}

func TestNormalizeCustomerLabel_CollapsesOverlongValues(t *testing.T) {
	m := newTestMetricsManager(t)

	require.Equal(t, CustomerOther, m.normalizeCustomerLabel("ETH1", strings.Repeat("x", maxCustomerLabelLength+1)))
	require.Equal(t, 1.0, testutil.ToFloat64(m.customerOverflow.WithLabelValues("ETH1")))
	edge := strings.Repeat("x", maxCustomerLabelLength)
	require.Equal(t, edge, m.normalizeCustomerLabel("ETH1", edge))
}

func histogramSampleCount(t *testing.T, h prometheus.Histogram) int {
	t.Helper()
	ch := make(chan prometheus.Metric, 1)
	h.Collect(ch)
	var pb dto.Metric
	require.NoError(t, (<-ch).Write(&pb))
	return int(pb.GetHistogram().GetSampleCount())
}

func TestNormalizeCustomerLabel_CollapsesInvalidUTF8WithoutSpendingBudget(t *testing.T) {
	m := newTestMetricsManager(t)

	require.NotPanics(t, func() {
		m.SetRelayMetrics(customerRequest("\xff\xfe", "eth_call", true, 40), nil)
	})
	require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"customer": CustomerOther, "method": "eth_call"}))
	require.Equal(t, 1.0, testutil.ToFloat64(m.customerOverflow.WithLabelValues("ETH1")))
	require.NotContains(t, m.customers.admitted["ETH1"], "\xff\xfe")
}

func TestNormalizeCustomerLabel_EmptyValueIsNoCustomer(t *testing.T) {
	m := newTestMetricsManager(t)

	m.SetRelayMetrics(customerRequest("", "eth_call", true, 40), nil)
	require.Equal(t, 1.0, customerTotal(t, m, map[string]string{"customer": CustomerNone, "method": "eth_call"}))
	require.Zero(t, testutil.ToFloat64(m.customerOverflow.WithLabelValues("ETH1")))
}
