package chainlib

import (
	"errors"
	"maps"
	"slices"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// A boot check or a re-verification passes on the node's own answer with the spec's value and fails
// on an answer with another value or on the node saying it does not know the method. Every other
// reply decided nothing about the node, and the url keeps its rotation state as it was (rulebook
// Part I, R-Q "Checks", Q156): a 5xx, a timeout, a transport failure, a body that is not the
// protocol's shape, an error reply that is neither method-unknown nor about the data the node holds,
// a failed head read. Such a check holds the url at boot: it waits outside rotation, still a route's
// last url, and is retried on the backoff. A re-verification leaves a url it had in rotation there,
// and one it held or refused as it was (admission registry, MAG-6424). The same reading was first
// built for a check asked outside a url's methods list (settleUnlisted, MAG-5861).

// notProtocolShape is a check's failure on a reply that is not the interface's protocol at all: no
// body, or one the interface cannot read as its message. It decided nothing (Q156: "a body that is
// not the protocol's shape"). A reply in the protocol's shape whose value is missing is not one: the
// node answered, with no value where the check expects one. Its text is the error's own.
type notProtocolShape struct{ err error }

func (e *notProtocolShape) Error() string { return e.err.Error() }
func (e *notProtocolShape) Unwrap() error { return e.err }

// answerVerdict is the error registry's reading of the node's error reply that err came with
// (answeredWith), or nil when it came with none.
func answerVerdict(err error) *common.RouterError {
	var answer *nodeAnswer
	if !errors.As(err, &answer) {
		return nil
	}
	return answer.verdict
}

// refusesRouter reports whether a verdict is the node refusing the router itself: its credentials,
// plan or access (rulebook class C6). A check that met one is read as before: the refusal path owns
// it (ticket 6269).
func refusesRouter(verdict *common.RouterError) bool {
	return verdict.Code == common.RouterErrorNodeUnauthorized.Code || verdict.Code == common.RouterErrorNodeAccessDenied.Code
}

// checkReason is the reason a check's failure carries itself (failedFor), before the deadline it
// may have run into: a wrong value found at the deadline is still a wrong value. FailureReason when
// it carries none.
func checkReason(err error) string {
	var classed *checkFailure
	if errors.As(err, &classed) {
		return classed.reason
	}
	return FailureReason(err)
}

// decidedNothing reports whether a check's failure decided nothing about the node (Q156): a
// transport failure or an HTTP error status (a 5xx, a 408) with no reply the registry reads as the
// node's word on the check, a timeout, a body that is not the protocol's shape, an error reply that
// is not method-unknown (unknown, a C2 or a C5 row, a C3 other than method-unknown), or a failed
// head read. A failure read by its own rules is not: a rate limit, a check the deadline never
// started, a check no method definition let run. Nor is a failure that is the node's answer: a wrong
// value, the node saying it does not know the method (a method-unknown reply, or a gRPC node's
// reflection that does not describe it), or that it does not hold the data the check asks for (a
// pruning check's answer). Nor a check the spec cannot build, or whose head read it cannot build (no
// head-read function for the url's collection, ReasonSpec): that is the spec's failure, and fails the
// url as before. Nor a refusal of the router (C6): any failure that carries the refusal path's own
// reading of one (NodeRefusal: HTTP 401, 402 or 403, gRPC 7 or 16, a gateway's 401, 402 or 403 in a
// gRPC status), the check's or the head read it needed, so the two readings cannot drift; the path
// counts it, and the check leaves the url out as the path expects (ticket 6269). A refusal the
// registry reads in a reply's body is one too.
func decidedNothing(err error) bool {
	var undescribed *undescribedMethod
	switch {
	case err == nil, IsRateLimitFailure(err), FailedCheck(err) == CheckNotRun, noMethodDefinition(err),
		nodeSaysMethodUnknown(err), errors.As(err, &undescribed), RefusalOf(err) != nil:
		return false
	}
	if verdict := answerVerdict(err); verdict != nil && (verdict.SubCategory.IsDataScope() || refusesRouter(verdict)) {
		return false
	}
	switch checkReason(err) {
	case ReasonRequestFailed, ReasonNodeError, ReasonDeadline, ReasonNoLatestBlock:
		return true
	case ReasonBadReply:
		var unshaped *notProtocolShape
		return errors.As(err, &unshaped)
	}
	return false
}

// inconclusiveCheck reports whether a check's verdict decided nothing and costs what an undecided
// check costs (holdsUndecided). A Warning check switches nothing off, failed or not, and is read as
// before.
func inconclusiveCheck(verification VerificationContainer, err error) bool {
	return EffectiveSeverity(verification) != spectypes.ParseValue_Warning && decidedNothing(err)
}

// settleInconclusive reads, once every url is verified, each verdict of a check the url ran within
// its methods list (settleUnlisted reads the ones outside it), kept or run. A failure that decided
// nothing (inconclusiveCheck) is undecided: it holds the url at boot, still a route's last url, and
// refuses an add-on check's service on the url as not run; a re-verification keeps the url, and the
// service, as they were (Q156, MAG-6424). A retry runs the check again on the backoff. The reading
// rests on the verdict alone, so a verdict a retry keeps reads as it did when it ran; only one that
// ran this pass is logged.
func settleInconclusive(checks []checkOutcome, unlisted map[string]string, logName string) {
	for i := range checks {
		check := &checks[i]
		if _, outside := unlisted[verdictKey(check.verification)]; outside || check.undecided || !inconclusiveCheck(check.verification, check.err) {
			continue
		}
		check.undecided = true
		if !check.kept {
			utils.FormatWarning("holding this node url as a route's last url until a check passes: the check decided nothing", check.err,
				utils.LogAttr("endpoint", logName),
				utils.LogAttr("verification", check.verification.Name),
				utils.LogAttr("reason", FailureReason(check.err)),
			)
		}
	}
}

// DecidedNothing reports whether this pass admitted the provider only on node urls it holds for
// checks that decided nothing (HeldUndecidedURLs, Q156): no url it verified for relays serves in
// rotation, one is so held, and none is held for anything else. Re-verification reads such a pass as
// it reads a rate limit: a provider in the pairing keeps its place and its demote count, and one out
// of it is not brought back on it (MAG-6424). A url a rate limit alone kept from answering has no
// verdict here, as servingError reads it. A url held for want of a method definition (MAG-5134)
// admits the provider as it did before: this pass decided that much. An admission no pass produced
// decided something.
func (a ProviderAdmission) DecidedNothing() bool {
	return a.servesOnlyUndecided(false)
}

// ServesOnlyUndecided reports whether the admission leaves the provider no node url in rotation and
// serves it only as a route's last url on urls held for checks that decided nothing about their node
// (URLHeldUndecided: a 5xx, a timeout, a body that is not the protocol's shape, MAG-6424, or an
// undecided check asked outside a url's methods list, MAG-5861). Such a provider stays in the pairing (Q156),
// but nothing proves it serves: the router publishes it as failing its verification and counts it
// out of the serving tier and the health seed, as it did when such a check refused it. A url a rate
// limit kept from answering keeps the state the last pass gave it (KeepingThrottledFrom), so one in
// rotation serves. A url held for want of a method definition (MAG-5134) serves the provider as it
// did before MAG-6424. An admission no pass produced serves.
func (a ProviderAdmission) ServesOnlyUndecided() bool {
	return a.servesOnlyUndecided(true)
}

// HeldCheck names what holds the provider's first held node url, by position: the first check the
// url is held for. It is the check a provider admitted only on held urls is published as failing
// (ServesOnlyUndecided). A hold kept from an earlier admission names the check that admission held the
// url for, so the name lasts as long as the hold. "" when no url is held.
func (a ProviderAdmission) HeldCheck() string {
	indices := slices.Sorted(maps.Keys(a.heldURLs))
	for _, index := range indices {
		if checks := a.heldURLs[index]; len(checks) > 0 {
			return checks[0]
		}
	}
	return ""
}

// servesOnlyUndecided is DecidedNothing, and with throttledServes ServesOnlyUndecided: a url a rate
// limit alone kept from answering serves when it is in rotation.
func (a ProviderAdmission) servesOnlyUndecided(throttledServes bool) bool {
	undecided := false
	for index, outcome := range a.pass {
		if IsWebSocketURL(outcome.served.Url) {
			continue
		}
		switch {
		case a.URLRefused(index):
		case a.URLHeldUndecided(index):
			undecided = true
		case a.URLHeld(index):
			return false
		case a.URLThrottled(index) && !throttledServes:
		default:
			if _, keep := a.AdmittedServices(outcome.served); keep {
				return false
			}
		}
	}
	return undecided
}

// undecidedServices are the services this pass refused on a url only for add-on checks that
// decided nothing (checkOutcome.undecided): no failure of the service's own that decided something,
// and none a retry kept.
func (a ProviderAdmission) undecidedServices() map[admissionKey]struct{} {
	var undecided map[admissionKey]struct{}
	decided := map[admissionKey]struct{}{}
	for _, outcome := range a.pass {
		if outcome.err != nil {
			continue
		}
		for _, check := range outcome.checks {
			service := refusedServiceFor(check.verification)
			if check.err == nil || service == "" || EffectiveSeverity(check.verification) != spectypes.ParseValue_PartialFail || inconclusive(check.err) {
				continue
			}
			key := serviceKey(outcome.url, service)
			if !check.undecided {
				decided[key] = struct{}{}
				continue
			}
			if undecided == nil {
				undecided = map[admissionKey]struct{}{}
			}
			undecided[key] = struct{}{}
		}
	}
	for key := range decided {
		delete(undecided, key)
	}
	return undecided
}

// WithUndecidedServicesOf keeps each service this pass refused on a url only for add-on checks that
// decided nothing as previous had it (Q156): refused, for the check previous refused it for, when
// previous refused it, and admitted otherwise. Boot refuses such a service, as it holds a url.
func (a ProviderAdmission) WithUndecidedServicesOf(previous ProviderAdmission) ProviderAdmission {
	undecided := a.undecidedServices()
	if len(undecided) == 0 {
		return a
	}
	kept := a.WithoutURLRefusals(nil)
	for key := range undecided {
		if check, refused := previous.refused[key]; refused {
			kept.refused[key] = check
			continue
		}
		delete(kept.refused, key)
	}
	return kept
}
