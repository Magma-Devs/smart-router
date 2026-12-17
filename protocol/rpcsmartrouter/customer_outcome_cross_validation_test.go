package rpcsmartrouter

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// Cross-validation that only the caller's own headers make impossible is refused before any provider
// is asked, as the caller's to fix (400 REQUEST_REFUSED). Nothing was cross-validated, and no
// smartrouter_cross_validation_* series counts it, so smartrouter_requests_outcome_total counts it
// once, router:REQUEST_REFUSED, outside the rate. Cross-validation the providers cannot staff for the
// operator's policy alone stays the fleet's: a cross-validated request, which R-D leaves to
// smartrouter_cross_validation_*, so it is not counted here. Through each HTTP listener and the real
// router, with three providers; the listener counts the request before it writes the reply.
func TestCustomerOutcome_CrossValidationOnlyTheCallersHeadersMakeImpossibleIsRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 2 * time.Second
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	one, four := 1, 4
	for _, tc := range []struct {
		name    string
		policy  *CrossValidationPolicy
		headers map[string]string
		callers bool
	}{
		{
			name: "the caller's max-participants",
			headers: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "4",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "1",
			},
			callers: true,
		},
		{
			name:   "the policy's max-participants",
			policy: &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &four}, AgreementThreshold: Bound{Floor: &one}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, iface := range failedReplyInterfaces() {
				t.Run(iface.name, func(t *testing.T) {
					labels := []string{"", "", ""}
					iface.headers = tc.headers
					iface.groupLabels = labels
					if tc.policy != nil {
						iface.crossValidationPolicies = []CrossValidationPolicyEntry{{
							ChainID: iface.chainID, ApiInterface: iface.apiInterface, Method: callerMadePolicyMethod(t, iface), CrossValidationPolicy: *tc.policy,
						}}
					}
					counters := newOutcomeCounters(t)
					iface.metricsManager = counters.manager
					urls := make([]string, len(labels))
					for i := range labels {
						urls[i] = newMethodRecordingUpstream(t, `{}`).url
					}
					read := startFailedReplyRouter(t, iface, urls...)()
					if tc.callers {
						require.Equal(t, http.StatusBadRequest, read.status, "the caller's refusal: %s", read.body)
						counters.requireCountedOnce(t, counted{outcome: string(metrics.RequestOutcomeRequestRefused), notFound: "false"})
						return
					}
					require.NotEqual(t, http.StatusBadRequest, read.status, "the fleet's refusal: %s", read.body)
					require.Zero(t, counters.sum(t, "smartrouter_requests_outcome_total", nil), "a cross-validated request is not counted here")
				})
			}
		})
	}
}
