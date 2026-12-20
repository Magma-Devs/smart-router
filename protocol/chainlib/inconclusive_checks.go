package chainlib

import (
	"errors"
	"maps"
	"slices"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A boot check or a re-verification passes on the node's own answer with the spec's value and fails
// on an answer with another value or on the node saying it does not know the method. Every other
// reply decided nothing about the node, and the url keeps its rotation state as it was (rulebook
// Part I, R-Q "Checks", Q156): a 5xx, a timeout, a transport failure, a body that is not the
// protocol's shape, an error reply that is not method-unknown (a data-scope one included, unless it
// answers a pruning check: notHeldAnswer), a failed head read. Such a check holds the url at boot: it
// waits outside rotation, still a route's last url, and is retried on the backoff. A re-verification
// leaves a url it had in rotation there, and one it held or refused as it was (admission registry,
// MAG-6424). The registry logs which, as it records the pass: the pass that read the verdict cannot
// tell (UndecidedChecks). The same reading was first built for a check asked outside a url's methods
// list (settleUnlisted, MAG-5861). A gRPC url whose connection could not be dialed is refused at
// boot, as before, and a re-verification keeps it as it was (URLRefusalRan).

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
// reflection that does not describe it), or that it does not hold the data the check asks for
// (notHeldAnswer: a pruning check's answer). Nor a check the spec cannot build, or whose head read it
// cannot build (no head-read function for the url's collection, ReasonSpec): that is the spec's
// failure, and fails the url as before. Nor a refusal of the router (C6): any failure that carries the
// refusal path's own reading of one (NodeRefusal: HTTP 401, 402 or 403, gRPC 7 or 16, a gateway's
// 401, 402 or 403 in a gRPC status), the check's or the head read it needed, so the two readings
// cannot drift; the path counts it, and the check leaves the url out as the path expects (ticket
// 6269). A refusal is read by its status alone (R-0.2), as the path and readUnlisted read it: an
// access-denied verdict the registry gives a reply with no such status (a REST 407 or 451, an XRPL
// noPermission) is an error reply that is not method-unknown, and decided nothing.
func decidedNothing(verification VerificationContainer, err error) bool {
	var undescribed *undescribedMethod
	switch {
	case err == nil, IsRateLimitFailure(err), FailedCheck(err) == CheckNotRun, noMethodDefinition(err),
		nodeSaysMethodUnknown(err), errors.As(err, &undescribed), RefusalOf(err) != nil, notHeldAnswer(verification, err):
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

// notHeldAnswer reports whether err is the node's answer that it does not hold the data the check
// asks for: a data-scope reply (C3: pruned, not there yet, a bare REST 404) to the check's own
// request, where the check asks for data (asksForData). The same reply to the head read a pruning
// check needed is that read failing, and to any other check (a chain id, a gas price, a simulate) it
// is a C3 that is not method-unknown: it decided nothing (Q156). A REST node that answers 404 to every
// path holds no less data than another; it answers none of the check's paths (MAG-6424).
func notHeldAnswer(verification VerificationContainer, err error) bool {
	verdict := answerVerdict(err)
	return verdict != nil && verdict.SubCategory.IsDataScope() && asksForData(verification) && FailedCheck(err) != CheckLatestBlock
}

// asksForData reports whether a check asks the node for data it may not hold: a pruning check, which
// asks for a block a distance below the head (LatestDistance) or as far back as an extension reaches
// (Extension: archive, whose rule is a depth in blocks), or a check that asks for a block by its
// number (GET_BLOCK_BY_NUM).
func asksForData(verification VerificationContainer) bool {
	return verification.LatestDistance != 0 || verification.Extension != "" ||
		verification.ParseDirective.FunctionTag == spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM
}

// inconclusiveCheck reports whether a check's verdict decided nothing and costs what an undecided
// check costs (holdsUndecided). A Warning check switches nothing off, failed or not, and is read as
// before.
func inconclusiveCheck(verification VerificationContainer, err error) bool {
	return EffectiveSeverity(verification) != spectypes.ParseValue_Warning && decidedNothing(verification, err)
}

// settleInconclusive reads, once every url is verified, each verdict of a check the url ran within
// its methods list (settleUnlisted reads the ones outside it), kept or run. A failure that decided
// nothing (inconclusiveCheck) is undecided: it holds the url at boot, still a route's last url, and
// refuses an add-on check's service on the url as not run; a re-verification keeps the url, and the
// service, as they were (Q156, MAG-6424). A retry runs the check again on the backoff. The reading
// rests on the verdict alone, so a verdict a retry keeps reads as it did when it ran. The pass logs
// none of it: which of the two the verdict costs is the router's to decide when it records the pass,
// and the router says so then (UndecidedChecks).
func settleInconclusive(checks []checkOutcome, unlisted map[string]string) {
	for i := range checks {
		check := &checks[i]
		if _, outside := unlisted[verdictKey(check.verification)]; outside || check.undecided || !inconclusiveCheck(check.verification, check.err) {
			continue
		}
		check.undecided = true
	}
}

// UndecidedCheck is one check of a node url that decided nothing about its node (Q156) in the pass
// that ran it. What it costs is the router's to decide when it records the pass: boot holds the url,
// or refuses the check's service on it, until a check passes, and a re-verification keeps them as
// they were (MAG-6424). The router logs which, naming the check.
type UndecidedCheck struct {
	// Index is the position of the check's node url in the list the pass verified (URLAt).
	Index int
	// Name is the check's.
	Name string
	// Service is the add-on or extension whose service on the url is all the check's failure costs;
	// "" for a check whose failure costs the url (a basic check, or an add-on check the spec made
	// mandatory), which holds the url.
	Service string
	// Method is the method the url's methods list leaves out, when the url was asked the check
	// although its list leaves the method out (settleUnlisted, MAG-5861); "" otherwise.
	Method string
	// Err is the check's failure.
	Err error
}

// UndecidedChecks are the checks that decided nothing about their node and ran in this pass, by node
// url in the order the pass verified them, and in the order each url ran them (UndecidedCheck). A
// verdict a retry kept was told when it ran, and a Warning check costs nothing. Nor is a check named
// whose service a failure that decided something refuses too: that failure is what refuses it.
func (a ProviderAdmission) UndecidedChecks() []UndecidedCheck {
	onlyUndecided := a.undecidedServices()
	var undecided []UndecidedCheck
	for index, outcome := range a.pass {
		for _, check := range outcome.checks {
			severity := EffectiveSeverity(check.verification)
			if !check.undecided || check.kept || severity == spectypes.ParseValue_Warning {
				continue
			}
			found := UndecidedCheck{Index: index, Name: check.verification.Name, Method: outcome.unlisted[verdictKey(check.verification)], Err: check.err}
			if service := refusedServiceFor(check.verification); service != "" && severity == spectypes.ParseValue_PartialFail {
				if _, only := onlyUndecided[serviceKey(outcome.url, service)]; !only {
					continue
				}
				found.Service = service
			}
			undecided = append(undecided, found)
		}
	}
	return undecided
}

// RefusesService reports whether the admission refuses service on the node url at index.
func (a ProviderAdmission) RefusesService(index int, service string) bool {
	url, ok := a.URLAt(index)
	if !ok {
		return false
	}
	_, refused := a.refused[serviceKey(url, service)]
	return refused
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
