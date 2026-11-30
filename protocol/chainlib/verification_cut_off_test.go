package chainlib

import (
	"errors"
	"fmt"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// A url runs its checks in the order of what failing one costs, so a hanging add-on
// check cannot keep a check that refuses the url from running (MAG-3950).
func TestInCostOrder_TheChecksThatRefuseTheUrlRunFirst(t *testing.T) {
	warning := baseCollectionOnly("node-info")
	warning.Severity = spectypes.ParseValue_Warning
	mandatory := addonScoped("mandatory-debug", "debug")
	mandatory.Severity = spectypes.ParseValue_Fail
	archive := archiveOnBaseCollection()
	archive.Name = "archive-pruning"
	in := []VerificationContainer{
		addonScoped("enabled", "debug"), warning, archive, baseCollectionOnly("chain-id"), mandatory, baseCollectionOnly("pruning"),
	}
	names := func(verifications []VerificationContainer) []string {
		out := make([]string, 0, len(verifications))
		for _, v := range verifications {
			out = append(out, v.Name)
		}
		return out
	}
	require.Equal(t, []string{"chain-id", "mandatory-debug", "pruning", "enabled", "archive-pruning", "node-info"}, names(inCostOrder(in)),
		"the url's checks first, then each service's, then the Warnings, each in the spec's order")
	require.Equal(t, "enabled", in[0].Name, "the parser's list is left as it was")
}

// A url refused only by checks the deadline cut off is still refused, since nothing
// proves it serves, but nothing that ran refused it: no strike. One a check that ran
// failed is refused under that check, whatever the deadline cut off besides.
func TestURLRefusalRan_ACheckTheDeadlineCutOffIsNoStrike(t *testing.T) {
	url := common.NodeUrl{Url: "https://a"}
	pass := func(errs ...error) ProviderAdmission {
		checks := make([]checkOutcome, 0, len(errs))
		for i, err := range errs {
			checks = append(checks, checkOutcome{verification: baseCollectionOnly(fmt.Sprint("check-", i)), err: err})
		}
		admission, _ := admissionFrom([]nodeUrlOutcome{{url: url, served: url, checks: checks}})
		return admission
	}

	cutOff := pass(errCheckNotRun, errCheckNotRun)
	require.True(t, cutOff.URLRefused(0), "nothing proves the url serves")
	require.False(t, cutOff.URLRefusalRan(0), "but nothing that ran refused it")
	require.False(t, cutOff.RefusalRan())
	require.Equal(t, CheckNotRun, FailedCheck(cutOff.URLRefusal(0)))

	failed := pass(errCheckNotRun, errors.New("wrong chain"))
	require.True(t, failed.URLRefusalRan(0), "a check that ran and failed is a strike")
	require.Equal(t, "check-1", FailedCheck(failed.URLRefusal(0)), "and the url is refused under it")
}

// A provider left with no url is refused under a check that failed, not under a url the
// deadline cut off before it got its turn.
func TestAdmissionFrom_AProviderIsRefusedUnderWhatFailed(t *testing.T) {
	a, b := common.NodeUrl{Url: "https://a"}, common.NodeUrl{Url: "https://b"}
	_, err := admissionFrom([]nodeUrlOutcome{
		{url: a, served: a, checks: []checkOutcome{{verification: baseCollectionOnly("chain-id"), err: errCheckNotRun}}},
		{url: b, served: b, checks: []checkOutcome{{verification: baseCollectionOnly("chain-id"), err: errors.New("wrong chain")}}},
	})
	require.Error(t, err)
	require.Equal(t, "chain-id", FailedCheck(err))
}

// A service check the deadline cut off decided nothing, as a rate-limited one: the
// service keeps the verdict the last pass gave it, refused or admitted, while a service
// whose check failed is refused.
func TestAdmissionFrom_AServiceCheckTheDeadlineCutOffKeepsItsLastVerdict(t *testing.T) {
	url := common.NodeUrl{Url: "https://a", Addons: []string{"debug", "trace"}}
	pass := func(traceErr error) ProviderAdmission {
		admission, err := admissionFrom([]nodeUrlOutcome{{url: url, served: url, checks: []checkOutcome{
			{verification: baseCollectionOnly("chain-id")},
			{verification: addonScoped("enabled", "debug"), err: errors.New("verification deadline exceeded")},
			{verification: addonScoped("trace", "trace"), err: traceErr},
		}}})
		require.NoError(t, err)
		return admission
	}
	debugOff := []RefusedService{{Service: "debug", Check: "enabled"}}

	cutOff := pass(errCheckNotRun)
	require.Equal(t, debugOff, cutOff.Refused(), "debug failed; trace never ran")
	require.NotNil(t, cutOff.Throttled(), "what this pass did not decide is kept from the last one")
	require.Equal(t, []RefusedService{{Service: "debug", Check: "enabled"}, {Service: "trace", Check: "trace"}},
		cutOff.KeepingThrottledFrom(pass(errors.New("trace_block is not available"))).Refused(), "trace stays off if the last pass refused it")
	require.Equal(t, debugOff, cutOff.KeepingThrottledFrom(pass(nil)).Refused(), "and on if it served")
}

// A url that serves only its add-ons and lost the last of them to a check this pass ran
// serves nothing, and the pass found that itself: a strike, like a refused url
// (MAG-5855). A verdict a retry kept, one the deadline cut off, a Warning, or a url
// that still serves something is none.
func TestRefusalRan_AStandaloneUrlThatLostItsLastService(t *testing.T) {
	debugOnly := common.NodeUrl{Url: "https://a", Addons: []string{"debug"}, StandaloneAddons: true}
	withBase := common.NodeUrl{Url: "https://b", Addons: []string{"debug"}}
	failedDebug := checkOutcome{verification: addonScoped("enabled", "debug"), err: errors.New("context deadline exceeded")}
	pass := func(url common.NodeUrl, checks ...checkOutcome) (ProviderAdmission, error) {
		return admissionFrom([]nodeUrlOutcome{{url: url, served: url, checks: checks}})
	}

	ran, err := pass(debugOnly, failedDebug)
	require.ErrorIs(t, err, errKeepsNothing, "the provider has nothing left to serve from")
	require.False(t, ran.URLRefused(0), "the url itself is not refused, only its service")
	require.True(t, ran.RefusalRan(), "a check that ran took the url's last service")

	kept := failedDebug
	kept.kept = true
	keptPass, err := pass(debugOnly, kept)
	require.ErrorIs(t, err, errKeepsNothing)
	require.False(t, keptPass.RefusalRan(), "a verdict a retry kept was already counted")

	cutOff, err := pass(debugOnly, checkOutcome{verification: addonScoped("enabled", "debug"), err: errCheckNotRun})
	require.NoError(t, err, "a check the deadline cut off refuses no service")
	require.False(t, cutOff.RefusalRan())

	warning := failedDebug
	warning.verification.Severity = spectypes.ParseValue_Warning
	warned, err := pass(debugOnly, warning)
	require.NoError(t, err, "a Warning switches nothing off")
	require.False(t, warned.RefusalRan())

	serving, err := pass(withBase, failedDebug)
	require.NoError(t, err, "the url still serves the base collection")
	require.False(t, serving.RefusalRan())
}
