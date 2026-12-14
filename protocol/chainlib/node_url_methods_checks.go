package chainlib

import (
	"fmt"
	"slices"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// A node url's `methods` list restricts the client methods the router sends it (MAG-5667). The
// router's own checks follow the list too (MAG-5861). A check whose method the list leaves out is
// not sent to the url when another url of the same provider runs that check itself: the url takes
// that url's verdict for it. Otherwise the url is asked anyway, as before, and a line says why.
//
// A check needs the method it calls, and a check measured from the chain head needs the head
// read's method as well. Leaving either out of the list puts the check outside it.

// borrowedCheck is a check a url left to another url of its provider: its verdict on this url is
// that url's in the same pass (resolveBorrowed).
type borrowedCheck struct {
	verification VerificationContainer
	// method is the method the url's list leaves out: the check's own, or the head read's.
	method string
	// sibling is the position, in the provider's node urls, of the url that runs the check.
	sibling int
}

// methodCover holds, per position in a provider's node urls, the checks the url runs itself. It is
// nil when no url of the provider has a methods list, and then no check is left to another url.
type methodCover struct {
	own []map[CheckID]struct{}
}

// methodCoverOf lists, before a pass dials anything, which checks each of the provider's node urls
// runs itself: its checks, less the ones skip-verifications names and the ones outside its methods
// list. It reads the urls from configuration only, so every url's decision in the pass rests on the
// same list, whatever order the urls' connections are verified in.
func (cf *ChainFetcher) methodCoverOf() methodCover {
	urls := cf.endpoint.NodeUrls
	if !slices.ContainsFunc(urls, func(url common.NodeUrl) bool { return len(url.Methods) > 0 }) {
		return methodCover{}
	}
	cover := methodCover{own: make([]map[CheckID]struct{}, len(urls))}
	for index, url := range urls {
		_, verified, _, verifications, _, err := cf.urlChecks(cf.chainParser, url)
		if err != nil {
			continue
		}
		head, headKnown := headMethod(cf.chainParser, verified)
		own := make(map[CheckID]struct{}, len(verifications))
		for _, verification := range verifications {
			if skipVerification(verified, verification.Name) {
				continue
			}
			if _, outside := checkOutsideMethods(verified, verification, head, headKnown); outside {
				continue
			}
			own[checkIDOf(verification)] = struct{}{}
		}
		cover.own[index] = own
	}
	return cover
}

// sibling is the first url of the provider, in configured order and other than the one at index,
// that runs the check itself.
func (c methodCover) sibling(index int, id CheckID) (int, bool) {
	for position, own := range c.own {
		if position == index {
			continue
		}
		if _, runs := own[id]; runs {
			return position, true
		}
	}
	return 0, false
}

// urlChecks is what a pass asks a node url: the url as its relay endpoint serves it (ServedAs),
// the url as it is verified (only the add-ons the spec defines), the add-on names the spec does
// not define, the url's checks in cost order, and whether it is a websocket, which answers only the
// checks the router widens to the websocket extension. On an error, served is the url as given
// when even ServedAs failed, and the error is the one the url's outcome carries.
func (cf *ChainFetcher) urlChecks(parser ChainParser, url common.NodeUrl) (served, verified common.NodeUrl, unknown []string, verifications []VerificationContainer, socket bool, err error) {
	served, err = ServedAs(parser, url)
	if err != nil {
		return url, url, nil, nil, false, err
	}
	verified = served
	verified.Addons, unknown = DefinedServices(parser, served.Addons)
	verifications, err = cf.nodeUrlVerifications(parser, verified)
	if err != nil {
		// Listing a url's checks fails only on add-ons the spec does not define,
		// which DefinedServices has just dropped.
		return served, verified, unknown, nil, false, chargedTo(CheckUnsupportedAddon, err)
	}
	verifications = inCostOrder(verifications)
	socket = IsWebSocketURL(verified.Url)
	if socket {
		verifications = socketVerifications(parser, verifications)
	}
	return served, verified, unknown, verifications, socket, nil
}

// headMethod is the method a url's head is read with: the GET_BLOCKNUM directive of the
// collections it serves, as readHead and the chain tracker ask for it.
func headMethod(parser ChainParser, url common.NodeUrl) (string, bool) {
	parsing, _, ok := parser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, url.Addons, url.InternalPath, url.ServesBaseCollection())
	if !ok || parsing == nil || parsing.ApiName == "" {
		return "", false
	}
	return parsing.ApiName, true
}

// checkOutsideMethods reports the method a url's methods list leaves out that the check needs: the
// one it calls, or, for a check measured from the chain head, the head read's. A url with no list
// takes every method.
func checkOutsideMethods(url common.NodeUrl, verification VerificationContainer, head string, headKnown bool) (string, bool) {
	if len(url.Methods) == 0 {
		return "", false
	}
	if method := verification.ParseDirective.ApiName; method != "" && !slices.Contains(url.Methods, method) {
		return method, true
	}
	if verificationNeedsHead(verification) && headKnown && !slices.Contains(url.Methods, head) {
		return head, true
	}
	return "", false
}

// headLeftOut reports whether a url's methods list leaves out the method its head is read with.
// A pass then does not read the url's head, which only a check outside the list would need.
func headLeftOut(parser ChainParser, url common.NodeUrl) bool {
	if len(url.Methods) == 0 {
		return false
	}
	head, known := headMethod(parser, url)
	return known && !slices.Contains(url.Methods, head)
}

// leaveToSiblings splits a url's checks into the ones it is asked and the ones another url of the
// provider answers for it: a check outside its methods list that another url runs itself. A check
// outside the list that no other url runs is asked anyway, and the warning names the list, since a
// node that answers only its listed methods fails it. A check skip-verifications names stays with
// the url, where it is skipped as before.
func (g *connectionGroup) leaveToSiblings(index int, url common.NodeUrl, verifications []VerificationContainer, cover methodCover, logName string) (asked []VerificationContainer, borrowed []borrowedCheck) {
	if len(url.Methods) == 0 {
		return verifications, nil
	}
	head, headKnown := headMethod(g.parser, url)
	asked = make([]VerificationContainer, 0, len(verifications))
	for _, verification := range verifications {
		method, outside := checkOutsideMethods(url, verification, head, headKnown)
		if !outside || skipVerification(url, verification.Name) {
			asked = append(asked, verification)
			continue
		}
		sibling, ok := cover.sibling(index, checkIDOf(verification))
		if !ok {
			utils.FormatWarning("asking this node url a check whose method its methods list leaves out: no other url of the provider runs the check", nil,
				utils.LogAttr("endpoint", logName),
				utils.LogAttr("verification", verification.Name),
				utils.LogAttr("method", method),
				utils.LogAttr("hint", "a node that answers only its listed methods fails this check; add a url with no methods list to the provider, or name the check in this url's skip-verifications"),
			)
			asked = append(asked, verification)
			continue
		}
		utils.FormatInfo("not asking this node url a check whose method its methods list leaves out: it takes the verdict of the provider's url that runs the check",
			utils.LogAttr("endpoint", logName),
			utils.LogAttr("verification", verification.Name),
			utils.LogAttr("method", method),
			utils.LogAttr("checkedAt", metrics.NodeLogName(g.cf.providerName(), g.cf.endpoint.NodeUrls[sibling].Url)),
		)
		borrowed = append(borrowed, borrowedCheck{verification: verification, method: method, sibling: sibling})
	}
	return asked, borrowed
}

// resolveBorrowed gives each check a url left to another url that url's verdict in this pass,
// once every url has been verified. The verdict is kept, not run: the url was not asked, so a
// failure is no strike against it (URLRefusalRan, Rerun), while the url that ran the check is
// struck as usual. A url whose check failed at its sibling is refused with it: its own claim to
// serve the chain rests on that url.
func resolveBorrowed(outcomes []nodeUrlOutcome, opts verifyOptions) {
	for index := range outcomes {
		for _, check := range outcomes[index].borrowed {
			outcomes[index].checks = append(outcomes[index].checks, borrowedVerdict(outcomes, index, check, opts))
		}
	}
}

// borrowedVerdict is the verdict of the url that runs check for the url at index. When that url
// gave none (it could not be dialed, was held off, or the deadline came first), a retry keeps
// the url's own verdict from the pass it retries, if it has one. Otherwise the check is not run:
// inconclusive, so no strike, and admission treats it as a check the deadline cut off.
func borrowedVerdict(outcomes []nodeUrlOutcome, index int, check borrowedCheck, opts verifyOptions) checkOutcome {
	sibling := outcomes[check.sibling]
	at := sibling.logName()
	id := checkIDOf(check.verification)
	verdict := checkOutcome{verification: check.verification, kept: true, checkedAt: at}
	for _, ran := range sibling.checks {
		if ran.checkedAt != "" || checkIDOf(ran.verification) != id {
			continue
		}
		if ran.err != nil {
			verdict.err = fmt.Errorf("checked at %s, since this url's methods list leaves out %s: %w", at, check.method, ran.err)
		}
		return verdict
	}
	if kept := opts.kept(index); kept != nil {
		for _, previous := range kept.checks {
			if previous.checkedAt != "" && checkIDOf(previous.verification) == id {
				previous.kept = true
				return previous
			}
		}
	}
	verdict.err = &VerificationFailure{Check: CheckNotRun, Err: fmt.Errorf("not checked: this url's methods list leaves out %s, and %s, the provider's url that runs the check, gave no verdict", check.method, at)}
	return verdict
}

// ownChecks drops the checks a url took from another url: a retry keeps only the verdicts the url
// gave itself, and takes the others afresh from the url that runs them (resolveBorrowed).
func ownChecks(checks []checkOutcome) []checkOutcome {
	return slices.DeleteFunc(slices.Clone(checks), func(check checkOutcome) bool { return check.checkedAt != "" })
}
