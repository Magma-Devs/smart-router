package chainlib

import (
	"context"
	"errors"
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
// that url's verdict for it, since the urls of one provider entry are one node (urls that act as
// independent nodes go in separate entries). It takes only a verdict that url's node gave (a pass,
// a wrong value, or the node not knowing the method), and only from a url that did not fail its own
// check of the chain in the pass; otherwise, once every url is verified, the url is asked the check
// itself (askItself). A check of the node's chain is never taken (chainIdentity): every url is asked
// its own, since a url on another chain would serve that chain's data. A check no other url runs, a
// check of the chain, and a check the url is asked after all, is asked anyway, and its verdict is
// read as the rulebook reads a boot check (Q156, settleUnlisted): a node that does not know the
// method fails only that method's route, which the list already keeps off the url, so the url keeps
// its listed methods; a wrong value fails the url, as before; a verdict that decided nothing holds
// the url as a route's last url until the check passes. A check of the chain is the exception to the
// first: a node that does not know the method cannot tell its chain, and passes only when another
// url of its provider entry passed the check itself (settleIdentity).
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

// methodCover holds, per position in a provider's node urls, the checks the url runs itself, by
// verdictKey: a check is taken only from a url that runs the same request on the same collection
// (internal path, connection type), not from one whose check merely shares its name. It is nil
// when no url of the provider has a methods list, and then no check is left to another url.
type methodCover struct {
	own []map[string]struct{}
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
	cover := methodCover{own: make([]map[string]struct{}, len(urls))}
	for index, url := range urls {
		_, verified, _, verifications, _, err := cf.urlChecks(cf.chainParser, url)
		if err != nil {
			continue
		}
		head, headKnown := headMethod(cf.chainParser, verified)
		own := make(map[string]struct{}, len(verifications))
		for _, verification := range verifications {
			if skipVerification(verified, verification.Name) {
				continue
			}
			if _, outside := checkOutsideMethods(verified, verification, head, headKnown); outside {
				continue
			}
			own[verdictKey(verification)] = struct{}{}
		}
		cover.own[index] = own
	}
	return cover
}

// sibling is the first url of the provider, in configured order and other than the one at index,
// that runs the check itself.
func (c methodCover) sibling(index int, verification VerificationContainer) (int, bool) {
	key := verdictKey(verification)
	for position, own := range c.own {
		if position == index {
			continue
		}
		if _, runs := own[key]; runs {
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

// chainIdentity reports whether a check tells the node's chain: it compares the node's answer with
// the spec's value (comparesValue), from no distance to the head, on every url of the collection (no
// extension), and a different answer refuses the url (Fail). These are the checks the lava-specs
// catalog's chain-identity guard reads as a spec's identity checks: chain-id on most chains, network
// on Bitcoin's, genesis on Tendermint's, and the few capability checks that compare a value so too.
// No url takes another url's verdict for one: a url's own node answers for its chain.
func chainIdentity(verification VerificationContainer) bool {
	return comparesValue(verification) && verification.LatestDistance == 0 && verification.Extension == "" &&
		EffectiveSeverity(verification) == spectypes.ParseValue_Fail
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
// provider answers for it: a check outside its methods list that another url runs itself, unless it
// tells the node's chain (chainIdentity). A check outside the list that no other url runs, and a
// check of the chain, is asked anyway, and listed in unlisted, by verdictKey, with the method the
// list leaves out, for settleUnlisted to read its verdict. A check skip-verifications names stays
// with the url, where it is skipped as before.
func (g *connectionGroup) leaveToSiblings(index int, url common.NodeUrl, verifications []VerificationContainer, cover methodCover, logName string) (asked []VerificationContainer, borrowed []borrowedCheck, unlisted map[string]string) {
	if len(url.Methods) == 0 {
		return verifications, nil, nil
	}
	head, headKnown := headMethod(g.parser, url)
	asked = make([]VerificationContainer, 0, len(verifications))
	for _, verification := range verifications {
		method, outside := checkOutsideMethods(url, verification, head, headKnown)
		if !outside || skipVerification(url, verification.Name) {
			asked = append(asked, verification)
			continue
		}
		sibling, ok := cover.sibling(index, verification)
		if identity := chainIdentity(verification); identity || !ok {
			why := "no other url of the provider runs the check"
			if identity {
				why = "the check tells the node's chain, which no other url answers for"
			}
			utils.FormatInfo("asking this node url a check whose method its methods list leaves out: "+why,
				utils.LogAttr("endpoint", logName),
				utils.LogAttr("verification", verification.Name),
				utils.LogAttr("method", method),
			)
			if unlisted == nil {
				unlisted = map[string]string{}
			}
			unlisted[verdictKey(verification)] = method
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
	return asked, borrowed, unlisted
}

// unlistedReading is how settleUnlisted reads a verdict of a check asked outside a url's methods
// list.
type unlistedReading int

const (
	// unlistedAsIs costs what it always has: a pass; a wrong value (another chain's id), refused
	// credentials, or a check the spec cannot build, which fail the url; or what main already reads
	// as deciding nothing (a rate limit, a check the deadline never started, no method definition).
	unlistedAsIs unlistedReading = iota
	// unlistedMethodUnknown is the node saying it does not know the method: that method's route
	// only fails, and the url's list already keeps it off the url (Q156).
	unlistedMethodUnknown
	// unlistedUndecided is any other failure: a timeout, an HTTP error status, an error reply that is
	// not method-unknown, a reply that is not the protocol's, a head read that failed so. It decided
	// nothing about the node (Q156: the url keeps its state, and at boot waits as a route's last url).
	unlistedUndecided
)

// readUnlisted reads a verdict of a check asked although the url's methods list leaves out the
// method it needs, as the rulebook reads a boot check (Q156). A refusal of the router (NodeRefusal:
// HTTP 401, 402 or 403, gRPC 7 or 16) is read as is, as the refusal path reads it (ticket 6269), as
// decidedNothing does for any other check (MAG-6424).
func readUnlisted(err error) unlistedReading {
	switch {
	case err == nil, IsRateLimitFailure(err), FailedCheck(err) == CheckNotRun, noMethodDefinition(err), RefusalOf(err) != nil,
		checkReason(err) == ReasonSpec:
		return unlistedAsIs
	case nodeSaysMethodUnknown(err):
		return unlistedMethodUnknown
	}
	switch FailureReason(err) {
	case ReasonMismatch, ReasonUnauthorized, ReasonSpec:
		return unlistedAsIs
	}
	return unlistedUndecided
}

// unlistedMethodFailure is a check's failure that costs the url nothing: the node does not know the
// method, which the url's methods list leaves out. Its text says so before the node's own.
type unlistedMethodFailure struct {
	method string
	err    error
}

func (e *unlistedMethodFailure) Error() string {
	return fmt.Sprintf("costs this url nothing: the node does not know %s, which the url's methods list leaves out: %s", e.method, e.err)
}
func (e *unlistedMethodFailure) Unwrap() error { return e.err }

// settleUnlisted reads each verdict of a check the url was asked although its methods list leaves
// out the method the check needs (unlisted, from leaveToSiblings), kept or run, as the rulebook
// reads a boot check (Q156: "fail = a wrong chain id, or a C3 row saying the method is unknown
// (that method's route only); inconclusive = ... the URL keeps its state"; Part I: no boot check
// removes the last provider that can serve a method).
//
// A method-unknown failure costs the url what a Warning check costs: nothing, and it is published
// (admit's warning, the health row), but on a check of the node's chain, which settleIdentity reads. A failure that decided nothing is undecided: it holds the url
// out of rotation, still a route's last url, and a retry runs it on the backoff (holdsUndecided). A
// wrong value fails the url as it always has. The reading rests on the verdict alone, so a verdict a
// retry keeps reads as it did when it ran; only one that ran this pass is logged.
func settleUnlisted(checks []checkOutcome, unlisted map[string]string, logName string) {
	for i := range checks {
		method, outside := unlisted[verdictKey(checks[i].verification)]
		if !outside {
			continue
		}
		check := &checks[i]
		switch readUnlisted(check.err) {
		case unlistedMethodUnknown:
			if chainIdentity(check.verification) {
				// The node cannot tell its chain: settleIdentity reads it, and it costs no less than a
				// wrong value here.
				continue
			}
			check.verification.Severity = spectypes.ParseValue_Warning
			var settled *unlistedMethodFailure
			if !errors.As(check.err, &settled) {
				check.err = &unlistedMethodFailure{method: method, err: check.err}
			}
			if !check.kept {
				utils.FormatInfo("keeping this node url for its listed methods: the node does not know a check's method, which its methods list leaves out",
					utils.LogAttr("endpoint", logName),
					utils.LogAttr("verification", check.verification.Name),
					utils.LogAttr("method", method),
				)
			}
		case unlistedUndecided:
			check.undecided = true
			if !check.kept {
				utils.FormatWarning("holding this node url as a route's last url until a check passes: the check, whose method its methods list leaves out, decided nothing", check.err,
					utils.LogAttr("endpoint", logName),
					utils.LogAttr("verification", check.verification.Name),
					utils.LogAttr("method", method),
				)
			}
		}
	}
}

// nodeVerdict reports whether a check's verdict is one the node gave: a pass, a value that is not
// the spec's (another chain's id, a block the node has pruned, a head too low), or the node saying
// it does not know the method, the rulebook's pass and fail (Q156). Any other verdict decided
// nothing about the node: a timeout, a transport failure, an HTTP error status, an error reply that
// is not method-unknown, a reply that is not the protocol's, a failed head read, a rate limit, a
// check the deadline cut off or a pass never ran. Only a verdict the node gave is taken from another
// url of the provider (borrowedVerdict).
func nodeVerdict(err error) bool {
	return err == nil || FailureReason(err) == ReasonMismatch || nodeSaysMethodUnknown(err)
}

// chainUnconfirmed reports whether a url did not pass, in this pass, a check of the node's chain it
// was asked itself (chainIdentity): its node may be another chain's, and its other verdicts that
// chain's node's. No url takes a verdict from it (borrowedVerdict).
func chainUnconfirmed(outcome nodeUrlOutcome) bool {
	return slices.ContainsFunc(outcome.checks, func(check checkOutcome) bool {
		return check.checkedAt == "" && check.err != nil && chainIdentity(check.verification)
	})
}

// unverifiedChain is a check of the node's chain a url fails: its node does not know the method,
// which the url's methods list leaves out, and no other url of the provider passed the check itself.
type unverifiedChain struct {
	method string
	err    error
}

func (e *unverifiedChain) Error() string {
	return fmt.Sprintf("its chain cannot be verified: the node does not know %s, which the url's methods list leaves out, and no other url of the provider passed the check: %s", e.method, e.err)
}
func (e *unverifiedChain) Unwrap() error { return e.err }

// settleIdentity reads, once every url is verified, a check of the node's chain (chainIdentity) a
// url was asked although its methods list leaves out the method, when the node says it does not
// know the method. The url's own answer decides whenever it gives one: the chain's value passes, a
// wrong value refuses the url, and an answer that decided nothing holds it (settleUnlisted). A node
// that does not know the method cannot tell its chain. The check passes when another url of the
// provider entry passed it itself in this pass: the urls of one entry are one node (urls that act
// as independent nodes go in separate entries), and that url's node told the chain. The verdict is
// then that url's (checkedAt). With no such url, the url's chain cannot be verified, and the url is
// refused as it was before methods lists restricted the router's checks.
func settleIdentity(outcomes []nodeUrlOutcome) {
	for index := range outcomes {
		outcome := &outcomes[index]
		for i := range outcome.checks {
			check := &outcome.checks[i]
			method, outside := outcome.unlisted[verdictKey(check.verification)]
			if !outside || check.checkedAt != "" || !chainIdentity(check.verification) || !nodeSaysMethodUnknown(check.err) {
				continue
			}
			if at, passed := chainPassedAt(outcomes, index, check.verification); passed {
				check.err, check.checkedAt = nil, at
				utils.FormatInfo("this node url's chain is its provider's: its node does not know a method of the chain's check, which its methods list leaves out, and another url of the provider passed the check",
					utils.LogAttr("endpoint", outcome.logName()),
					utils.LogAttr("verification", check.verification.Name),
					utils.LogAttr("method", method),
					utils.LogAttr("checkedAt", at),
				)
				continue
			}
			var unverified *unverifiedChain
			if !errors.As(check.err, &unverified) {
				check.err = &unverifiedChain{method: method, err: check.err}
			}
		}
	}
}

// chainPassedAt names a url of the provider, other than the one at index, that passed verification
// itself in this pass.
func chainPassedAt(outcomes []nodeUrlOutcome, index int, verification VerificationContainer) (string, bool) {
	key := verdictKey(verification)
	for position, other := range outcomes {
		if position == index || other.err != nil {
			continue
		}
		for _, check := range other.checks {
			if check.checkedAt == "" && check.err == nil && verdictKey(check.verification) == key {
				return other.logName(), true
			}
		}
	}
	return "", false
}

// resolveBorrowed gives each check a url left to another url that url's verdict in this pass,
// once every url has been verified. The verdict is kept, not run: the url was not asked, so the
// failed run is the other url's alone (Rerun, the failed-check counter). A url whose check failed
// at its sibling is refused with it: the urls of one provider entry are one node, so what the
// check found there it found here. When the sibling ran the check this pass, the failure counts
// toward this url's grace too (ranAtSibling, URLRefusalRan), so re-verification refuses both on
// the same pass, as it would a url asked the check itself. When more than one
// other url runs the check, the verdict is the first one's in configured order (methodCover.sibling).
//
// A check whose verdict the url cannot take (borrowedVerdict) goes to askItself: the url is asked
// it once the pass is over. Every verdict is read as one of a check outside the url's methods list
// (unlisted, settleUnlisted).
func resolveBorrowed(outcomes []nodeUrlOutcome, opts verifyOptions) {
	for index := range outcomes {
		outcome := &outcomes[index]
		for _, check := range outcome.borrowed {
			verdict, taken := borrowedVerdict(outcomes, index, check, opts)
			if !taken {
				utils.FormatInfo("asking this node url a check whose method its methods list leaves out: the provider's url that runs the check gave no verdict of its node, or did not pass the chain's check",
					utils.LogAttr("endpoint", outcome.logName()),
					utils.LogAttr("verification", check.verification.Name),
					utils.LogAttr("method", check.method),
					utils.LogAttr("checkedAt", outcomes[check.sibling].logName()),
				)
				outcome.askItself = append(outcome.askItself, check)
				continue
			}
			outcome.checks = append(outcome.checks, verdict)
			outcome.leftOut(check)
		}
	}
}

// leftOut lists check among the ones whose verdict is read as one of a check outside the url's
// methods list (settleUnlisted).
func (o *nodeUrlOutcome) leftOut(check borrowedCheck) {
	if o.unlisted == nil {
		o.unlisted = map[string]string{}
	}
	o.unlisted[verdictKey(check.verification)] = check.method
}

// borrowedVerdict is the verdict of the url that runs check for the url at index: one its node gave
// (nodeVerdict), at a url that did not fail its own check of the chain in this pass
// (chainUnconfirmed). When that url gave none (it could not be dialed, was held off, the deadline
// came first, or its node's answer decided nothing), a retry keeps the url's own verdict from the
// pass it retries, if it has one the retry does not run again. Otherwise the verdict is not taken:
// the url is asked the check itself (askItself).
func borrowedVerdict(outcomes []nodeUrlOutcome, index int, check borrowedCheck, opts verifyOptions) (checkOutcome, bool) {
	sibling := outcomes[check.sibling]
	at := sibling.logName()
	key := verdictKey(check.verification)
	if sibling.err == nil && !chainUnconfirmed(sibling) {
		for _, ran := range sibling.checks {
			if ran.checkedAt != "" || verdictKey(ran.verification) != key {
				continue
			}
			if !nodeVerdict(ran.err) {
				break
			}
			verdict := checkOutcome{verification: check.verification, kept: true, checkedAt: at, ranAtSibling: !ran.kept}
			if ran.err != nil {
				verdict.err = fmt.Errorf("checked at %s, since this url's methods list leaves out %s: %w", at, check.method, ran.err)
			}
			return verdict, true
		}
	}
	if kept := opts.kept(index); kept != nil {
		for _, previous := range kept.checks {
			if (previous.checkedAt != "" || previous.askedAfter) && verdictKey(previous.verification) == key && !opts.reruns(check.verification, previous.err, true) {
				previous.kept, previous.ranAtSibling = true, false
				return previous, true
			}
		}
	}
	return checkOutcome{}, false
}

// askItself asks a url, once every url is verified, the checks it left to another url of its
// provider whose verdict it could not take (resolveBorrowed), on its own connection, as its pass
// asks a check: a check measured from the head reads the url's head first, and the pass's deadline
// stops what has not started. The url waited on the other url before it was asked, so a check the
// deadline cut off decided nothing, as any undecided check outside its list (holdsUndecided): it
// holds the url, and is no strike. A url that could not be dialed or listed is not asked, and one
// the pass has not dialed is dialed only before the deadline.
func (g *connectionGroup) askItself(ctx context.Context, outcome *nodeUrlOutcome) {
	if len(outcome.askItself) == 0 || outcome.err != nil {
		return
	}
	var router ChainRouter
	if ctx.Err() == nil {
		var err error
		if router, err = g.dial(ctx); err != nil {
			outcome.err = chargedTo(CheckConnect, deadlineContext(ctx, fmt.Errorf("connect: %w", err)))
			outcome.head = spectypes.NOT_APPLICABLE
			return
		}
	}
	verifications := make([]VerificationContainer, len(outcome.askItself))
	for i, check := range outcome.askItself {
		verifications[i] = check.verification
	}
	var latestBlock uint64
	var headErr error
	if needsLatestBlock(outcome.verified, verifications) && ctx.Err() == nil {
		var head int64
		head, headErr = g.head(ctx, router, outcome.verified)
		outcome.head, outcome.headErr = head, headErr
		if headErr == nil {
			latestBlock = uint64(head)
		}
	}
	for _, check := range outcome.askItself {
		verification := check.verification
		var verifyErr error
		switch {
		case verificationNeedsHead(verification) && headErr != nil:
			verifyErr = &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", headErr)}
		case ctx.Err() != nil:
			verifyErr = errCheckNotRun
		default:
			verifyErr = g.check(ctx, router, verification, latestBlock)
		}
		verdict := checkOutcome{verification: verification, err: verifyErr, askedAfter: true, undecided: FailedCheck(verifyErr) == CheckNotRun}
		outcome.checks = append(outcome.checks, verdict)
		outcome.leftOut(check)
		if verifyErr != nil && readUnlisted(verifyErr) == unlistedAsIs && !verdict.undecided {
			utils.FormatWarning("failed verification on provider startup", outcome.nodeError(verifyErr), utils.LogAttr("verification", verification.Name), utils.LogAttr("endpoint", outcome.logName()))
		}
	}
}

// ownChecks drops the checks a url took from another url, and the ones it left to another url and
// was asked after all (askedAfter): a retry keeps only the verdicts of the checks the url is asked
// in its pass, and takes the others afresh from the url that runs them (resolveBorrowed), which
// falls back on the dropped verdicts.
func ownChecks(checks []checkOutcome) []checkOutcome {
	return slices.DeleteFunc(slices.Clone(checks), func(check checkOutcome) bool { return check.checkedAt != "" || check.askedAfter })
}
